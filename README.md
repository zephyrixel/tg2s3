# tg2s3

S3-compatible object storage backed by Telegram supergroups or channels.
Object bytes are stored as Telegram documents. SQLite under `./data` stores
metadata, Telegram message references, multipart state, CORS overrides, and
garbage-collection state. Optional [upload packing](#upload-packing) lets
serial uploads from clients such as Cloudreve share one Telegram message.

The default transport is the Bot API. An optional MTProto transport
can be selected for streaming Telegram downloads and larger document chunks.
The transport is recorded for every stored block, so existing Bot API objects
remain readable when new objects use MTProto.

Direct uploads with a known `Content-Length` (or `x-amz-decoded-content-length`
for `aws-chunked`) stream through bounded 1 MiB pipes. Up to
`transfer.max_concurrent_uploads` documents per request can be in flight. When the
decoded length is unknown, the transport determines how a PUT or UploadPart
reaches Telegram.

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

This is a single-process local service. Stop the server before running
`inspect`, `doctor`, `compact`, `pack` or `gc` on the same volume. Writers take an exclusive
catalog lock (`<database>.tg2s3.lock`). Offline readers share the lock.
Do not move or replace the database or lock file while it is open. Do not
share one data directory between instances using different catalog paths.
Back up your data directory and preserve each bot identity. Objects are stored
in plaintext in the configured Telegram chats.

## Configuration and startup

Copy [config.example.toml](config.example.toml) to `config.toml`, then fill
in the Telegram bot token, numeric chat ID and S3 credentials. Keep this file
readable only by the operator and the service account.

```sh
cp -n config.example.toml config.toml
# Edit config.toml before starting the service
cargo run -- serve
# Or select another file
cargo run -- --config /etc/tg2s3/server.toml serve
```

All commands read the same TOML file. Relative paths start in its directory.
Unknown settings cause a startup error. Restart the process after changes.
`init`, `doctor`, `inspect` and `gc --limit 100` also accept `-c PATH`.
`inspect` works offline with just the catalog paths. See
[cleanup and recovery](#cleanup-and-recovery) for offline GC commands.

**Upgrading from environment variables** — Stop the old service and back up
the catalog and session files before the first start. Move your settings
into TOML. tg2s3 ignores the old `.env`, `TG2S3_*` and `RUST_LOG` settings.
For a Bot API proxy, set `telegram.proxy_url` explicitly. Use the original
bot, chat and data paths for the global storage. For
example, this configuration initializes two private buckets on one chat.

```toml
[telegram]
bot_token = "replace-with-bot-token"
chat_id = -1001234567890

[s3]
access_key = "replace-with-admin-key"
secret_key = "replace-with-admin-secret"

[buckets.assets]
[buckets.cloudreve]
```

### Multiple buckets

Each table under `buckets` creates a bucket on startup if needed. Quote a
name containing dots, for example `[buckets."my.images"]`. Existing buckets
remain in SQLite. A bucket created through the S3 API uses the global
Telegram storage and starts private. Removing a table leaves its data intact.

```toml
[buckets.photos]
access_key = "photos-client"
secret_key = "replace-with-photos-secret"
public_read = true
public_max_age = 3600
telegram.chat_id = -1002222222222

[buckets.files]
public_prefixes = ["images/", "shared/"]

[buckets.files.telegram]
bot_token = "replace-with-second-bot-token"
chat_id = -1003333333333
```

- The global S3 key administers every bucket. A bucket key sees only its
  own bucket, including in `ListBuckets` and copy requests. Access keys must
  be unique. Omit the global pair to serve only scoped keys or public reads.
- A bucket without Telegram overrides shares the global client. A bucket
  with overrides inherits missing options and has a dedicated storage
  binding. Switching backend selects that backend's default chunk size.
  Provide a matching MTProto channel selector when changing chats.
  Independent stores have separate session files by default.
- All buckets share the catalog, transfer limits, bandwidth, spool budget
  and GC worker. Each block retains its original store and backend. Changes
  to write routing leave existing documents in place. Keep the original
  storage settings available for reads and cleanup. Startup rejects missing
  stores with live blocks or unknown sends, and rejects changes to the
  verified bot or chat of a binding. If only queued messages remain in a
  retired store, missing settings block its cleanup and fail `doctor`.
  No other store takes over those messages.
- If all buckets specify their own storage, the global token and chat can
  be omitted on a new deployment. Creating arbitrary additional buckets
  through S3 requires global Telegram storage.
- `s3.allow_anonymous = true` grants full control including deletion. It
  is for isolated testing and cannot be combined with keys or scoped public
  reads.

## Upload packing

Packing is off by default. To enable it just for Cloudreve, add
`packing = true` to its existing bucket table. The other settings below
show the defaults. A bucket can also opt out of global packing with
`packing = false`, independently of its Telegram settings.

```toml
[packing]
enabled = false
idle_secs = 10
max_age_secs = 60
max_pending_bytes = 1_073_741_824

[buckets.cloudreve]
packing = true
```

**A successful packed write relies on local disk until Telegram confirms
the message.** The service validates the body, syncs the appended bytes
and commits their offsets to SQLite using full WAL synchronization. GET,
Range, HEAD and copy work immediately. Keep `<db_path>.packs` (by default
`data/tg2s3.sqlite3.packs`) on persistent storage. Protect its plaintext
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
See [pack recovery](#pack-recovery) for operational commands.

## Docker

Set `listen = "0.0.0.0:9000"` at the top of `config.toml`. Compose mounts the
file read-only at `/app/config.toml`. Ensure the container's unprivileged
`tg2s3` account can read it. Keep `data_dir = "data"` for the persistent
`tg2s3-data` volume at `/app/data`.

```sh
docker compose up -d --build
```

The `serve` command applies SQLx migrations, checks SQLite integrity,
verifies Telegram permissions and initializes the configured buckets.

### Local Telegram Bot API with Compose

The optional `compose.local-bot-api.yaml` overlay builds the Bot API server
from the upstream Telegram source and runs it only on the Compose network. It
mounts the Bot API working directory at the same absolute path in both
containers because local `getFile` responses contain absolute file paths.
Absolute paths must resolve inside `telegram.bot_api.files_root`
(default `/var/lib/telegram-bot-api`); point this at your read-only mount
when using a custom location.

Store the API ID and hash from `my.telegram.org` in two local files named
`telegram-api-id` and `telegram-api-hash`, one value per file. Compose mounts
these as secrets only in the Bot API container. Make both readable by its
service user (UID 101). In the relevant Telegram table, set
`[telegram.bot_api]` with `local_files = true` and `endpoint = "http://telegram-bot-api:8081"`. Log
each affected bot out of the public Bot API once, then start the overlay.

```sh
docker compose -f compose.yaml -f compose.local-bot-api.yaml up -d --build
docker compose -f compose.yaml -f compose.local-bot-api.yaml logs -f telegram-bot-api tg2s3
```

Port 8081 stays on the Compose network. The health check waits for HTTP,
then tg2s3 verifies each bot and chat. The Dockerfile pins the upstream
source revision.

The `telegram-bot-api-data` volume is a separate disk budget from
`tg2s3-data`. Local `getFile` may prepare complete files there, so size it for
the largest concurrent downloads plus the files retained by the Bot API; the
tg2s3 garbage collector does not prune this volume.

#### Local Bot API disk sizing

In local mode, `getFile` asks the Bot API server to download the complete
Telegram document and returns an absolute local path. tg2s3 then reads only
the requested range from that path. A Cloudreve range request can therefore
consume one complete tg2s3 block on the Bot API volume even when the client
requested only a few bytes.

Let `D` be `transfer.max_concurrent_downloads` and `U` be
`transfer.max_concurrent_uploads`:

```text
tg2s3 process working set ~= 1 MiB * (D + U) + Telegram SDK overhead
recommended volume ~= (unique block bytes likely retained locally
                       + local Bot API working set) * 1.25
```

The local Bot API working set is the important term. It is not bounded by
tg2s3's transfer buffer or by the concurrency settings, because tg2s3 does
not control Bot API/TDLib file eviction. With the defaults of `D=16` and `U=4`,
reserve about `20 MiB` plus SDK and filesystem overhead for tg2s3 transfer
buffers, then add the unique data expected to be read through the local
Bot API. For example, fully reading a 4 GiB object normally makes
roughly 4 GiB of its blocks eligible for the local working directory, so a
5-6 GiB volume is a practical minimum for that workload. If 100 GiB of unique
objects may be read and retained, plan for at least 125 GiB and monitor the
volume. Keep additional free space for SQLite/TDLib metadata and filesystem
overhead.

Check the current usage with:

```sh
docker compose -f compose.yaml -f compose.local-bot-api.yaml \
  exec telegram-bot-api du -sh /var/lib/telegram-bot-api
```

Do not remove files from this volume while the Bot API server is running. To
reclaim all local copies, stop the stack and remove/recreate only the
`telegram-bot-api-data` volume after accepting that subsequent reads will
download the blocks again.

### MTProto backend

Use this backend when Bot API `getFile` behavior or its public file-size limit
is unsuitable. It uses the same BotFather bot account, but also requires an
API ID and API hash from `my.telegram.org`:

```toml
[telegram]
backend = "mtproto"
# Keep bot_token and chat_id in this table.

[telegram.mtproto]
api_id = 123456
api_hash = "replace-with-api-hash"
channel_username = "storage_channel"
# channel_access_hash = 1234567890123456789
# session_file = "data/mtproto.session.sqlite3"
connections = 3
# media_connections = 8
# auxiliary_sessions = 2

[transfer]
max_concurrent_uploads = 4
max_concurrent_downloads = 16  # Global limit, including read-ahead.
```

Configure exactly one of `channel_username` and `channel_access_hash` under
`telegram.mtproto`. The resolved channel must match
`telegram.chat_id`. On the first start, tg2s3 signs the bot into MTProto and
persists the authorization session separately from `tg2s3.sqlite3`; back up
both files together and restrict the session file permissions. The bot must
be an administrator of the channel or supergroup, with message posting and
deletion available.

#### Parallel file transfers

`connections` defaults to 3 per MTProto storage. It sets both limits
below. An explicit limit overrides the common value in the same table.
A bucket's `[buckets.NAME.telegram.mtproto]` settings take precedence over
global values, including a bucket's common value over either global limit.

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

## Cloudreve and CDN delivery

Set Cloudreve's S3 endpoint to `https://s3.example.com`, enable forced
path-style addressing and use the configured bucket, region and key pair.
For private shares, use a private bucket and let Cloudreve generate
presigned URLs. A URL without its signature will work for any object you
mark public, including after a share expires. Keep private shares outside
public prefixes.

### Public images and private downloads

- Public access is opt-in. Set `public_read = true` on an image bucket or
  `public_prefixes = ["images/"]` for a literal, case-sensitive key prefix.
  The trailing slash distinguishes `images/a.png` from `images-old/a.png`.
  Only object GET and HEAD are public. Listing, writes and management
  still require a signature. Invalid signatures fail even on public paths.
- An unsigned public object defaults to `Cache-Control: public, max-age=300`.
  Set `s3.public_max_age` or override it per bucket. Stored `Cache-Control`
  and `Expires` take precedence. Use the correct `Content-Type` and a long
  immutable cache lifetime only for content-addressed keys. For reusable
  names, use a short lifetime, purge on changes or change `?v=...` in the
  public URL. A previously cached object can outlive a deletion or a policy
  change. Purge the CDN when revoking public access.
- Private downloads default to `private, no-store`. Header-authenticated
  clients can read explicit cache metadata. Presigned URLs default to
  `private, no-store` even when the object has public cache metadata.
  Explicit signed response overrides apply on a full 200 response.
  Errors, uploads, health checks and management responses use `no-store`.
- Conditional GET and HEAD return validators and cache metadata on 304.
  A matching strong ETag in `If-Range` allows a 206 resume. A stale tag,
  weak tag or date requests the full object because writes can share a
  timestamp. Unsatisfiable ranges return `416` with `Content-Range: bytes */size`.
  See [HTTP conditional requests](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.5).

### Reverse proxies

Preserve the signed HTTP method, original `Host` including port, encoded
path and query. Generate separate links for GET and HEAD. Keep caching off
on the S3 API and private download hosts. Some caches convert HEAD to GET
on a miss, which invalidates SigV4. See
[Nginx proxy_cache_convert_head](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_cache_convert_head)
and [Cloudflare cache behavior](https://developers.cloudflare.com/cache/concepts/cache-behavior/).

On a separate public image host, cache only unsigned full reads. The
following Nginx example keeps the bucket in the path, includes the method
and query in the cache key, and sends range requests to the origin.
Place the first two directives under `http` and the location inside the
public host's `server` block. Restrict other paths on that host.

```nginx
# http block
proxy_cache_path /var/cache/nginx/tg2s3 keys_zone=images:10m max_size=2g;
map "$request_method|$http_authorization|$http_range|$args" $skip_images {
    default 1;
    "~^(GET|HEAD)\\|\\|\\|(v=[A-Za-z0-9._-]+)?$" 0;
}

# Inside the public image server, with a path-style bucket named images
location /images/ {
    proxy_pass http://127.0.0.1:9000;
    proxy_set_header Host $http_host;
    proxy_cache images;
    proxy_cache_convert_head off;
    proxy_cache_key "$scheme|$request_method|$http_host|$request_uri";
    proxy_cache_bypass $skip_images $http_x_amz_date $http_x_amz_security_token;
    proxy_no_cache $skip_images $http_x_amz_date $http_x_amz_security_token;
    proxy_set_header Range $http_range;
    proxy_set_header If-Range $http_if_range;
}
```

### Browser uploads

The default CORS rule allows all origins and headers for GET, POST, PUT,
DELETE and HEAD. It exposes `ETag`, `Content-Disposition`, `Content-Range`
and `Accept-Ranges`. OPTIONS preflight results have a 3600 second lifetime.
Responses vary by `Origin`. Narrow `cors.allowed_origins` to your own sites
when appropriate.

`PutBucketCors` stores an ordered bucket override in SQLite. The first rule
matching the origin, method and all requested headers applies. An unmatched
preflight returns 403. Origins and allowed headers support one wildcard per
pattern. Deleting the override restores the TOML defaults.

### Request logs

Logs go to stderr. Command results such as `inspect` listings go to stdout.
With the top-level setting `log = "info"`, each S3 request produces one
`S3 response ready` event when the headers are ready. Match its `request_id`
to the client's `x-amz-request-id`. The event includes the method, bucket
when available, HTTP status and elapsed milliseconds. Failures include the
S3 code and any retry delay in seconds. Authorization failures and throttling
use `warn`, internal errors use `error`, and ordinary misses use `info`.

For a GET, the matching download event reports bytes produced for the HTTP
layer and elapsed milliseconds through completion, failure or interruption.
A `Telegram read rate limited` warning records the operation, error, wait
and retry decision when a cooldown starts or grows. Concurrent reports of
the same pause are logged at debug level. Enable
`tg2s3::telegram::grammers::download=debug` for segment DC, offset, byte
count and latency.

A failure after the headers can truncate a 200 or 206 response. A multi-object
delete can also return 200 with individual errors.
The log summarizes those failures and the XML response identifies the keys.

Use `log = "warn,tg2s3=debug"` to include request paths, hosts and interrupted
downloads. Paths can reveal private object names. The S3 logger omits query
strings, authorization headers and payload hashes. Telegram errors retain
the method and HTTP status or the RPC code and name when available. Bot API
response descriptions can contain credentials and are omitted.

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

## Compatibility

tg2s3 implements [`s3s::S3`](https://docs.rs/s3s/0.17.0/s3s/trait.S3.html).
`s3s` handles routing, SigV4, XML, `aws-chunked` framing and S3 error responses.
tg2s3 applies bucket permissions, transfer limits and object conditions against
the SQLite catalog and Telegram storage.

The implemented surface includes bucket/object CRUD, ListObjects and
ListObjectsV2, metadata, conditional requests, Range GET, CopyObject,
DeleteObjects, multipart upload, SigV4, presigned URLs, CORS, and path-style
routing. Set `s3.public_host = "s3.example.com"` for virtual-hosted requests
to `bucket.s3.example.com`. Include any configured non-default port in the Host header.
Plain GET and HEAD requests to `/healthz` and `/readyz` on the service host
check liveness and SQLite readiness. On bucket hosts these paths refer to
objects. Both `/bucket` and `/bucket/` address the bucket. Additional
slashes in object keys are preserved.

Object and multipart listings support `encoding-type=url`. Signed GET and HEAD
accept the [six response header overrides](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html).
The inert `v` query parameter participates in signing. Include it before
generating a presigned URL. Send write metadata and checksums as HTTP
headers. Presigned writes reject attempts to pass these in the query string.
DeleteObjects checks each supplied ETag independently and reports mismatches
in the response XML.

PUT and UploadPart verify `Content-MD5`, signed SHA-256 payloads and one
additional checksum (CRC32, CRC32C, CRC64NVME, SHA-1 or SHA-256). Use SigV4
header authentication for `aws-chunked`, including unsigned payloads with
a checksum trailer. Anonymous uploads require an unframed payload. A bad digest, signature
or decoded length prevents publication. A PUT can also request a
server-computed checksum with `x-amz-checksum-algorithm`. Ordinary uploads
default to CRC64NVME.

Multipart completion combines stored part digests without reading Telegram.
`FULL_OBJECT` supports CRC32, CRC32C and CRC64NVME. `COMPOSITE` supports
CRC32, CRC32C, SHA-1 and SHA-256. All parts must use the same algorithm.
Declare it at initiation when combining different sources in parallel.
Otherwise, new parts reuse the algorithm of an existing part, and range
copies can inherit the source object's algorithm. Use consecutive part
numbers starting at 1 for composite or explicitly checksummed uploads.
GET and HEAD accept
`x-amz-checksum-mode: ENABLED` and `partNumber`. Use `GetObjectAttributes`
for the stored checksum, size, ETag, storage class and paginated part details.

Within a storage binding, `CopyObject` shares the source documents and
preserves the checksum and part boundaries. `UploadPartCopy` can share
byte ranges across document boundaries. It reads bytes to compute digests
when no matching source part exists. Between stores, both operations stream
through tg2s3 to the destination bot and chat using one transfer slot.
A physical whole-object copy becomes a single part with a new checksum and
ETag. Selecting a different checksum algorithm in `CopyObject` is unsupported.

Versioning, ACLs, tags, server-side encryption, lifecycle, Object Lock,
notifications, replication, website hosting and Select return
standard S3 `NotImplemented` responses. Unsupported subresources and versioned
deletes are rejected before any mutation, including an entire DeleteObjects
batch if any entry has a `VersionId`. Requests for unsupported encryption,
access grants, tagging, retention or non-`STANDARD` storage are rejected.

For rclone, use a preconfigured bucket with `--s3-provider Other` and
`--s3-no-check-bucket` to skip CreateBucket requests with an ACL. Leave
`--s3-acl` unset. Older clients that always send a canned ACL are unsupported.

## Telegram requirements

- Rust 1.96 or newer, or Docker
- A BotFather bot
- A private Telegram supergroup or channel where the bot is an administrator
- Automatic message deletion disabled in that chat

Grant the bot permission to post and delete messages. Missing post
permission stops the writer. Missing deletion permission leaves affected
jobs blocked and makes `doctor` fail. Public Bot API mode defaults to 16 MiB
chunks because of the public `getFile` download limit. A colocated local
Bot API Server can be selected with
`telegram.bot_api.local_files = true` and a custom `telegram.bot_api.endpoint`.

The MTProto backend additionally needs an API ID/API hash and persistent
session storage. It defaults to 128 MiB chunks when `telegram.document_size` is omitted
and does not use the local Bot API cache.

## Storage boundaries and Multipart listing

The S3 HTTP adapter owns signing, headers, XML and status codes. The object
service owns write conditions, transfer limits and read leases; its SQLite
catalog serializes metadata changes. The transfer layer sees the Telegram
adapter through a byte-stream block interface, independent of HTTP/S3.

Multipart lists use S3 markers. Active uploads sort by object key and then by
initiation time; same-key/same-time IDs break ties. Replay both returned
markers when an upload ends a page. The upload ID retains its cursor position
if the upload completes or is aborted after a page is read. Lists are not a
snapshot across requests. AWS compatibility is limited to the operations this service
implements; directory buckets and S3 versioning are not implemented.

## Database migrations

Migration files are kept in the repository-level `migrations/` directory and
are embedded into the binary by SQLx. Production migrations are forward-only;
back up the SQLite volume before upgrading. Finish multipart uploads before
upgrading. Old markers, parts without checksums and old completion receipts
are unsupported. Use the previous release to verify and bind any unbound
catalog and save bucket CORS overrides that use snake_case fields. Reapply
those overrides with PutBucketCors after upgrading. The MTProto authorization session is a
separate SQLite file and is not part of SQLx migrations.

The range-read migration replaces duplicate listing and ordinal indexes with
an offset index and adds indexes for upload recovery. SQLite can reuse freed
pages without shrinking the database file on disk.

The S3 manifest migration preserves existing documents and converts each
stored CORS override into a single rule. Older objects remain readable.
Checksums and original multipart boundaries that were never recorded
cannot be recovered from the catalog. Older multipart objects still support
byte ranges and return `NotImplemented` for `partNumber`.

The lifecycle migration replaces stored reference counts with indexed
lookups in the object and multipart manifests. It preserves existing
documents, parts, upload attempts, completion receipts and storage bindings.
Existing multipart deadlines stay at seven days from creation. Old
`orphan` jobs become `blocked` and keep their error and retry history. The migration
queues unowned staged documents. Previously committed documents that have
neither references nor a queue entry stay blocked as `legacy_untracked`
for manual review.

The local pack migration rebuilds the block, manifest and GC queue tables
to support local placement. Allow disk space for the table copies and WAL
during the upgrade even with packing disabled. Existing document IDs and
byte offsets are preserved. No Telegram re-upload is needed.

The compact manifest migration rebuilds the object and multipart tables.
It keeps existing object IDs, byte ranges, S3 part numbers and checksums.
It stores object spans in byte order and uses integer references for pending
part spans. Ordinary PUTs now publish their final manifest directly. A small
reservation protects the bucket and tracks staged sends until publication.
Allow space for the table copies and WAL during the first upgrade.

SQLite reuses free pages after migration or deletion. To return that space
to the filesystem, stop the service, back up the volume and run
`tg2s3 compact` with the same configuration. This optional offline command
applies any pending catalog migrations, checkpoints the WAL, runs SQLite
[`VACUUM`](https://www.sqlite.org/lang_vacuum.html) and reports the catalog
size before and after in bytes. Allow up to twice the database size in
free space for the vacuum step. The command does not contact Telegram,
run recovery or touch pack files. If compaction fails after migrations
commit, those upgrades remain in place.

For an upgrade, stop the service and back up the complete volume. Run
`tg2s3 doctor` with the original storage configuration, then `tg2s3 inspect`.
Check the integrity, foreign keys, reference anomalies and pending jobs
before starting `serve` or running live GC. The migration itself sends no
delete requests. Test on a copy first. After new writes or remote deletions,
fix forward to avoid restoring stale message references.

The original global store uses storage ID zero. Each dedicated store binds
its verified numeric bot and chat IDs. A token rotation for the same bot is
allowed. The service rejects stored Telegram data without a binding and
refuses changes to an existing storage identity.

## Cleanup and recovery

An S3 deletion takes effect at the SQLite commit. Removing the last object
or multipart span queues the document in that same transaction. A copy of
even a small range keeps the entire Telegram document alive. Downloads pin
the blocks they read until they finish or disconnect.

```toml
[telegram]
cleanup_backend = "original"

[lifecycle]
interval_secs = 300
limit = 100
multipart_ttl_hours = 24
```

Each bucket can override `telegram.cleanup_backend`. The default `original`
uses the protocol recorded when the block was uploaded. Select `bot_api` or
`mtproto` to choose a deletion protocol independently of writes and reads.
Both protocols must verify the same bot and chat. If a protocol needed only
for deletion is unavailable, `serve` warns and blocks affected jobs.
`doctor` exits with an error. Required read and write protocols must verify
before the server starts.

The [Bot API deletion window](https://core.telegram.org/bots/api#deletemessage)
ends at 48 hours. Jobs with an unknown message date go to Telegram for a
decision. With `MTProto`, the bot may attempt
[MTProto deletion](https://core.telegram.org/method/channels.deleteMessages)
of older messages. Telegram decides whether to allow it. Message deletion
provides no guarantee of physical erasure. The worker leaves the local
Bot API file cache alone.

One worker groups jobs by storage, chat and deletion protocol. Each batch
contains at most [100 messages](https://core.telegram.org/bots/api#deletemessages).
Success and explicit absence complete a job. Transient failures back off
from 30 seconds to one hour. Telegram rate limits pause all stores using
the same bot, including after a restart. Permission errors, an expired
window and other permanent failures stay blocked until operator action.

### Offline inspection and operator commands

```sh
tg2s3 inspect
tg2s3 inspect --attempts --limit 50
tg2s3 inspect --blocked --limit 50
tg2s3 inspect --blocked --storage-id 0 --reason permission_denied --after 123 --limit 50
tg2s3 gc --dry-run --limit 100
tg2s3 gc retry --storage-id 0 --reason permission_denied
tg2s3 gc ack-deleted --storage-id 0 --chat-id=-1001234567890 --message-id 123
tg2s3 gc --limit 100
```

- `inspect` checks SQLite integrity, foreign keys, queue and reference
  consistency. It reports bucket count, unknown sends, pending and blocked
  jobs, the earliest pending time and local pack usage. `--blocked` lists message
  locators and reasons. Pass the last `block_id` as `--after` for the next page.
- `inspect --attempts` lists sends whose outcome is unknown, including the
  chat, backend, attempt ID, size and Telegram filename. For the next page,
  pass the last `cursor` as `--after` while the catalog is unchanged. Use
  `attempt_id` to correlate a row with logs or a pack.
- `gc --dry-run` shows currently due candidates and local routing decisions.
  It omits future maintenance work and cannot verify remote access. Both
  inspection and preview require an up-to-date catalog. They skip migrations,
  recovery and network access. An uncheckpointed WAL requires
  temporary space for a private copy of the catalog and log.
- `gc retry` requeues only unreferenced blocked messages matching both the
  storage and reason. Fix the permission, configuration or policy first.
  **Only use `gc ack-deleted` after independently confirming remote deletion.**
  It forgets one queued, unreferenced message matching all three identifiers.
  Both commands take the writer lock and update local state only.
- `gc` without a subcommand or `--dry-run` is live. It performs normal startup
  recovery and may delete remote messages. It reports completed, retried,
  blocked and skipped work, expired uploads and receipts, and newly queued stale blocks.
  `lifecycle.limit` sets separate budgets for maintenance and remote work. The
  background worker continues full maintenance batches without waiting a full
  interval. It also wakes when references are released or retries are due.

### Pack recovery

Stop `serve` before running these commands. `inspect` shows pending pack
count and bytes, oldest age, failures, unconfirmed sends and retained local
bytes. Use `--packs` for individual records and paginate by `block_id`.

```sh
tg2s3 inspect --packs --limit 50
tg2s3 inspect --packs --after 123 --limit 50
tg2s3 pack flush
tg2s3 pack retry --id 123
```

- `pack flush` connects to Telegram, seals open packs and sends eligible
  ones. It exits with an error if work is still blocked or awaiting retry.
  The error identifies one blocked pack. For new failures, `pack flush`
  and `inspect --packs` include the upstream status when available, such as
  `request_rejected/403` for the Bot API or
  `request_rejected/400/FILE_PART_INVALID` for MTProto.
  `serve` automatically resumes eligible jobs after a cooldown.
- For `failed`, fix the reported cause, then run `pack retry --id ID`.
  This offline command requeues one pack. Run `pack flush` or start `serve`
  to send it.
- For `unknown`, check the chat for `tg2s3-<attempt_id>.pack`. A lost reply
  or crash may have left a message there. The worker keeps the local bytes
  and pauses the pack. Only use `pack retry --id ID --accept-duplicate`
  if you accept that another message may be created. The original attempt
  stays visible in `inspect --attempts` for investigation.

### Upload recovery

New multipart uploads expire 24 hours after creation by default. The stored
deadline stays fixed if configuration changes. UploadPart, UploadPartCopy
and CompleteMultipartUpload hold a lease against automatic expiry while
active. The maintenance timer skips ordinary PUTs. Identical completion
requests can replay a receipt for seven days, even if the key changes.

Before sending each Telegram document, tg2s3 records the attempt in SQLite.
Once the message ID is confirmed, the catalog adopts the document or queues
it for cleanup. Startup aborts interrupted ordinary PUTs and queues confirmed
blocks that an interrupted upload never attached to a part. Saved multipart
parts remain resumable until expiration.

A lost response can leave an unknown send. The service preserves that record
and never automatically resends or guesses a message ID. Stop `serve` and run
`tg2s3 inspect --attempts`. Look for the listed filename in the indicated chat.
Direct uploads use `tg2s3-<attempt_id>.part` and packs use
`tg2s3-<attempt_id>.pack`. Keep the catalog and bot identity together.
