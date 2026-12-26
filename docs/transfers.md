# Transfers and storage

## Uploads and downloads

Direct uploads with a known `Content-Length` (or `x-amz-decoded-content-length`
for `aws-chunked`) stream through bounded 1 MiB pipes. Up to
`transfer.max_concurrent_uploads` documents per request can be in flight. When the
decoded length is unknown, the transport determines how a PUT or UploadPart
reaches Telegram. [Browser POST](s3.md#browser-uploads) uses this same
streaming path even with a known HTTP length. The header covers the entire
form. The parser validates the actual file size and final boundary before
publication.

- **MTProto** streams 512 KiB segments and holds the last segment until
  more input arrives, the document reaches its chunk boundary or the
  request ends. It needs no spool space, even with
  `transfer.upload_spool_limit = 0`.
- **Bot API** determines each document's exact length with an anonymous
  file under `data_dir/upload-spool`. Closing the reader releases the file
  and its reservation, including on cancellation. Named files left by older
  releases are outside this budget and are no longer removed on startup.

`transfer.upload_spool_limit` applies only to unknown-length Bot API uploads
(8 GiB shared by default). Allow space for at least one chunk per concurrent
upload. A file may be much larger than the quota. An exhausted quota returns
`503 SlowDown` without publishing a partial object. Setting it to `0` disables
nonempty requests on this path. You can omit the setting for MTProto-only
deployments. Leave separate space for the catalog, WAL and durable packs.

HEAD reads only object metadata. Range GET seeks to the first matching block
and pins just the blocks needed for the response. GET waits for the first
data frame before sending success headers. Near the end of a block, a spare
download slot can open the next block while the client consumes the current
one. With MTProto this starts the first data RPC for that block. Each
request can open at most one block ahead. Later stream failures are logged
with the request ID, block number and number of bytes produced.

With MTProto, GET, Range and streaming copies use precise MTProto reads.
The service rounds the physical range out to 1 KiB boundaries and splits
it at Telegram's 1 MiB boundaries, with at most 512 KiB per RPC. A small file
inside a pack needs less than 2 KiB of extra data for alignment. The first
request runs alone. As the reader continues, one GET can use all spare
`transfer.max_concurrent_downloads` slots. Segments start as soon as they enter
the queue and are delivered in order.

Let `D` be the configured download concurrency (default 16). A completed
MTProto GET segment immediately frees its network slot. A separate pool
bounds speculative data across all readers to `D - 1` segments of at most
512 KiB each, including the first segment of the next block. This lets other
readers make progress while a slow client holds buffered results. Streaming
copies reserve one slot across blocks to avoid waiting on their own upload.
With `D = 1`, downloads run serially without speculation.

Each MTProto client keeps up to 256 document references in memory. A cache
hit skips the Telegram message lookup, including when seeking within a video
or reading another file from the same pack. The service checks the document
ID and size and refreshes a rejected reference once per segment. Readers
requesting the same physical segment share the in-flight request. The last
disconnect stops further reads, though an RPC already submitted to MTProto
can still finish. Completed file data is not cached.

## Transfer limits

`transfer.max_object_size` sets the maximum size of a complete object (50 GiB by
default, configurable up to 5 TiB). Larger single PUTs and multipart objects
return `400 EntityTooLarge`. Each object is split automatically into documents
of up to `telegram.document_size` bytes. Local Bot API and MTProto configurations
accept chunk sizes above 2 GB. Choose a size your backend accepts for a single
document. For MTProto, check Telegram's
[file part limits](https://core.telegram.org/api/config#upload-max-fileparts-default).
A 2 GiB document requires 4096 parts. With a limit of 4000 parts, set
`telegram.document_size` to at most `2097152000` bytes (2000 MiB).
Public Bot API mode requires chunks of at most 20 MiB for downloads.

`transfer.max_concurrent_transfers` is the global
in-flight transfer limit, shared by all clients. `transfer.max_wait_secs`
bounds admission waiting. If no slot becomes available, the service
returns `503 SlowDown` with `Retry-After: 5`. When a Telegram rate limit
blocks a direct upload, `Retry-After` gives the remaining bot cooldown in
seconds. Uploads and cleanup share this deadline across restarts.

`transfer.upload_idle_timeout_secs` (300 by default) limits how long PUT and
UploadPart wait for the next bytes from the S3 client. An idle request
returns `400 RequestTimeout` and releases its transfer slot. Rate limiting,
spooling, and backend writes do not count toward this wait.

`telegram.request_timeout_secs` (300 by default) bounds inactivity during
Bot API file transfers. Each upload frame consumed by the HTTP client resets
the wait for progress. Downloads time out while waiting for headers or the
next chunk. Time spent serving a slow S3 reader is excluded. Bot API control
requests keep a total deadline per attempt.

For MTProto, `telegram.request_timeout_secs` bounds each download and temporary
upload RPC. An auxiliary `getFile` uses at most half that budget before
falling back once to the primary within the original deadline. A timed-out
auxiliary pauses for 30 seconds. Endpoint discovery and dialing each use at
most a third of the RPC budget, capped at five seconds. A transport-level
429 pauses new media connections to the affected DC for 30 seconds.
Readers on the same client share a Telegram flood cooldown. A read can wait up to
`telegram.mtproto.max_flood_wait_secs` (default 30) and retry once. Longer
waits or a repeated flood return `503 SlowDown` with `Retry-After` before
headers are sent. A failure after headers interrupts the stream. An ambiguous
send outcome is never retried automatically.

`transfer.upload_rate_bps` and `transfer.download_rate_bps` apply global
byte-per-second backpressure. A value of `0` disables that rate. Upload
throttling can return `SlowDown` if the next bounded wait exceeds
`transfer.max_wait_secs`; download throttling applies backpressure while the
response stream is being produced.

Increasing the chunk size changes the number and size of documents while
the streaming pipe remains 1 MiB per in-flight document. When the public endpoint is behind
Cloudflare, its request-body limit still applies before tg2s3 receives the
request, so Cloudreve multipart parts must remain below that limit or use a
direct/DNS-only S3 endpoint.

## Upload packing

Packing is off by default. To enable it just for Cloudreve, add
`packing = true` to its route. The other settings below
show the defaults. A bucket can also opt out of global packing with
`packing = false`, independently of its Telegram settings.

```toml
[packing]
enabled = false
idle_secs = 10
max_age_secs = 60
max_pending_bytes = 1_073_741_824

[routes.cloudreve]
packing = true
```

**A successful packed write relies on local disk until Telegram confirms
the message.** The service validates the body, syncs the appended bytes
and commits their offsets to the catalog. GET,
Range, HEAD and copy work immediately. Keep the pack directory on persistent storage.
SQLite appends `.packs` to the catalog path (default `data/tg2s3.sqlite3.packs`).
PostgreSQL uses `data_dir/postgres-<catalog-id>.packs`. Protect its plaintext
contents and back it up together with the stopped catalog. Losing it can
lose acknowledged data. Startup truncates uncommitted tails and refuses
to serve if a required file is missing or short.

- Full `telegram.document_size` documents stream directly. For each PUT or
  UploadPart, only the final fragment smaller than both the chunk size and
  `packing.max_pending_bytes` is eligible for packing. With the MTProto
  default of 128 MiB, a known-length 300 MiB request streams two full documents and can
  pack the remaining 44 MiB. The public Bot API defaults to 16 MiB.
- If there is too little space after streaming a prefix, the tail streams
  directly too. The prefix and tail share one S3 checksum and commit in a
  single part manifest. Exact multiples bypass the pack budget entirely.
- An active multipart upload has exclusive use of its current tail. Parts
  of the same upload take turns appending. A part can fill that document
  and continue in a new one. For example, after five 25 MiB parts, the sixth
  writes 3 MiB to finish a 128 MiB document and 22 MiB to the next one.
  Both spans commit together under one S3 part number, ETag and checksum.
- Completion, abort or expiry releases any still-referenced open tail.
  A PUT or a new upload borrows the fullest compatible idle document that
  fits its first write. Only the same bucket, store and protocol can share
  a document. This preserves existing pre-uploads and avoids splitting
  independent small objects across documents.
- A full document seals immediately. Otherwise `idle_secs` counts from
  the latest successful append and `max_age_secs` from the first. The
  earlier deadline wins. An append already in progress can finish first.
  These deadlines control sealing. Telegram confirmation can come later.
- Known-length bodies stream into uncommitted space in the pack files.
  PUTs that fit in the 128 KiB write buffer finish reading before waiting
  for the bucket tail. Disconnects and validation failures roll back the
  append.
- For an unknown-length MTProto request, only a last document **under
  512 KiB** is eligible for packing. A document of exactly 512 KiB
  finishes directly. Bot API requests can pack any
  eligible final fragment after spooling.
- `max_pending_bytes` covers all buckets, including reserved space,
  failed sends and files held by readers. At 90% the worker prioritizes
  sealing the largest idle document. On Unix the service also checks
  filesystem space, leaving up to 16 MiB (1% on small volumes) for the
  catalog and WAL. Allow extra room for other writers and filesystem overhead.
- A request that fits entirely in a pack waits up to `transfer.max_wait_secs`
  (5 seconds by default) for space. Cleanup or rollback wakes waiting
  requests. The deadline starts at the first shortage and stays fixed.
  A timeout returns `503 SlowDown` with `Retry-After: 5`. Set the wait to
  `0` for immediate rejection. This setting also controls transfer admission
  and upload bandwidth waits.

Packing accepts only `enabled`, `idle_secs`, `max_age_secs` and
`max_pending_bytes`. Unknown or removed packing fields fail configuration
validation.

The Bot API sends a sealed pack as one document. With MTProto,
[MTProto streamed uploads](https://core.telegram.org/api/files#streamed-uploads)
pre-upload a full 512 KiB segment once the writer has flushed at least one
byte beyond it. At sealing, the last segment carries the final part count
even when it is exactly 512 KiB. No empty part is sent.
Up to four segments per document share the global upload slots. A rollback
discards any temporary upload ID that saw the uncommitted bytes. Only a
validated, committed and sealed pack can be finalized and sent.

During a Telegram cooldown the worker keeps acknowledged progress in memory.
If Telegram identifies a missing segment, the worker reads just that range
from the sealed pack and retries with the same upload ID. A repeated miss,
more than four distinct misses, an invalid ID or a restart triggers a fresh
upload from disk. An ambiguous final send still requires manual recovery.
Direct streams have no local copy to replay. On failure the client can retry
the PUT or the affected multipart part.

While packing is active, direct and packed sends share a schedule per
bot and chat. Multi-document streams can send a short burst against the
same [chat budget](https://core.telegram.org/bots/faq#my-bot-is-hitting-limits-how-do-i-avoid-this).
Telegram cooldowns survive restarts. During a cooldown packed writes
continue within the local quota. Startup still verifies Telegram access.

Once Telegram confirms the message, new reads switch to it atomically.
Existing local reads finish before file removal. Deleting the last
reference discards an unsent pack or queues the remote document for GC.
A shared document retains deleted bytes until its last reference goes
away. Disabling packing stops new appends and lets existing jobs drain.
See [pack recovery](operations.md#pack-recovery) for operational commands.

## Parallel file transfers

`connections` defaults to 3 per MTProto storage. It sets both limits
below. An explicit limit overrides the common value in the same table.
A store's `[stores.NAME.mtproto]` settings take precedence over
global values, including a store's common value over either global limit.

| Setting | Where it applies | Default behavior |
| --- | --- | --- |
| `media_connections` | Each DC advertising a compatible [media endpoint](https://core.telegram.org/api/datacenter#parallel-sessions) | Up to 3 dedicated sockets, reused for 60 seconds after the last transfer |
| `auxiliary_sessions` | Home DC when dedicated media is unavailable or disabled | Primary connection plus up to 3 independent bot logins |

The two pools never stack on one DC. Other DCs without a media route use
the ordinary connection. A failed media dial falls back to that connection.
The primary session handles message sends, lookups, reference refreshes and
deletes. Only file parts can use other connections.

**Upgrading from single-connection mode** — `media_connections = 0` now
disables only dedicated media sockets. Use `connections = 0` with no
overrides to disable both pools, or `auxiliary_sessions = 0` to keep only
the previous media pool.

Sessions start one at a time when all ready connections are busy. Uploads
and downloads share these connections, including parts of a single document,
pack pre-uploads and repairs. Global `transfer.max_concurrent_uploads` and
`transfer.max_concurrent_downloads` bound in-flight parts. Ordinary connections
can carry multiple outstanding RPCs per session. Dedicated media sockets
serve one request at a time, so a single read there is also bounded by
`media_connections`. If you see frequent rate-limit warnings, try lowering
`max_concurrent_downloads` from 16 to 8. Compare throughput on the same large
object after the auxiliary sessions are ready.

Keep `<session_file>.aux/` with the primary session, including in backups.
Each numbered SQLite file holds an independent authorization. Protect these
files like the bot token. Never copy a primary session into an auxiliary
slot. Reducing the limit leaves unused files in place for later reuse.

The logs show the home DC, available media routes and the ready session
count. A login flood wait pauses further logins while established clients
continue transferring. File rate limits apply across sessions. Enable
`tg2s3::telegram::grammers::auxiliary=debug` to see individual assignments.

In MTProto mode each upload block is sent as a Telegram document and reads
use MTProto range downloads. No Bot API `getFile` call or local Bot API file
cache is involved. The default chunk size is 128 MiB when
`telegram.document_size` is omitted. Set it explicitly to tune memory and Telegram
request behavior. Switching the backend does not move old messages. Existing
blocks continue to use the backend stored in their metadata, so keep the
MTProto credentials available while live blocks need MTProto reads or
the configured deletion policy uses that protocol.
