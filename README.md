# tg2s3

S3-compatible object storage backed by a Telegram supergroup or channel.
Object bytes are stored as Telegram documents; SQLite under `./data` stores
metadata, Telegram message references, multipart state, CORS overrides, and
garbage-collection state.

The default transport is the Bot API. An optional `grammers` MTProto transport
can be selected for streaming Telegram downloads and larger document chunks.
The transport is recorded for every stored block, so existing Bot API objects
remain readable when new objects use grammers.

Uploads with a known `Content-Length` (or `x-amz-decoded-content-length` for
`aws-chunked`) stream into Telegram through bounded 1 MiB pipes. Without a
decoded length, tg2s3 buffers one document at a time in an
anonymous file under `TG2S3_DATA_DIR/upload-spool` to determine its exact size.
Up to `TG2S3_UPLOAD_CONCURRENCY` documents per request can be in flight. The
file and its quota reservation are released when its reader closes, including
on cancellation. Startup removes old `.part` files left by previous releases.

`TG2S3_MAX_SPOOL_BYTES` limits **concurrent disk use** across uploads (8 GiB
by default). A file may be much larger than this quota. Allow room for at
least one chunk per concurrent upload. An exhausted quota returns
`503 SlowDown` without publishing a partial object. Setting the quota to
`0` disables nonempty uploads that lack a length. Known-length uploads use
no spool space. The quota does not guarantee free space on the volume.

HEAD reads only object metadata. Range GET seeks to the first matching block
and pins just the blocks needed for the response. GET waits for the first
data frame before sending success headers. Near the end of a block, a spare
download slot can open the next block while the client consumes the current
one. Each request can look ahead by one block. Disconnecting cancels that
work. Later stream failures are logged with the request ID, block number and
number of bytes produced.

This is a single-process local service. All commands take an exclusive
database ownership lock (`<database>.tg2s3.lock`); stop the server before
running a separate `inspect`, `doctor`, or `gc` command on the same volume.
Do not move or replace the database or lock file while it is open. Do not
share one data directory between instances using different catalog paths.
Telegram is not a replicated object store: back up `./data` and preserve the same Bot identity. Objects are stored
in plaintext in the configured Telegram chat.

## Docker

Copy `.env.example` to `.env`, set the Bot token, chat id, S3 credentials, and
the external endpoint settings, then start the service:

```sh
cp .env.example .env
# edit .env
docker compose up -d --build
```

The container stores its SQLite database in the `tg2s3-data` volume. The
`serve` command automatically creates the directory, applies all SQLx
migrations, checks SQLite integrity, verifies Telegram permissions, creates
the buckets in `TG2S3_INIT_BUCKETS`, and starts the S3 endpoint. No AWS CLI,
rclone, Cloudreve, or `sqlx-cli` is required at runtime.

### Local Telegram Bot API with Compose

The optional `compose.local-bot-api.yaml` overlay builds the Bot API server
from the upstream Telegram source and runs it only on the Compose network. It
mounts the Bot API working directory at the same absolute path in both
containers because local `getFile` responses contain absolute file paths.
Absolute paths must resolve inside `TG2S3_LOCAL_BOT_API_FILES_ROOT`
(default `/var/lib/telegram-bot-api`); point this at your read-only mount
when using a custom location.

Set `TELEGRAM_API_ID` and `TELEGRAM_API_HASH` in `.env`, log the bot out from
the public Bot API once, then start the overlay:

```sh
docker compose -f compose.yaml -f compose.local-bot-api.yaml up -d --build
docker compose -f compose.yaml -f compose.local-bot-api.yaml logs -f telegram-bot-api tg2s3
```

The overlay sets `TG2S3_LOCAL_BOT_API=true` and uses
`http://telegram-bot-api:8081`. Port 8081 is intentionally not published to
the host or Cloudflare. Its health check calls `getMe`, so tg2s3 waits for the
Bot API server to accept authenticated requests. `TELEGRAM_BOT_API_REF` pins
the upstream source ref; update it deliberately and rebuild the image when
upgrading.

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

Let `D` be `TG2S3_DOWNLOAD_CONCURRENCY` and `U` be
`TG2S3_UPLOAD_CONCURRENCY`:

```text
tg2s3 process working set ~= 1 MiB * (D + U) + Telegram SDK overhead
recommended volume ~= (unique block bytes likely retained locally
                       + local Bot API working set) * 1.25
```

The local Bot API working set is the important term. It is not bounded by
tg2s3's transfer buffer or by the concurrency settings, because tg2s3 does
not control Bot API/TDLib file eviction. For `D=4` and `U=4`, reserve about
`8 MiB` plus SDK and filesystem overhead for tg2s3 transfer buffers, then add
the unique data expected to be read through
the local Bot API. For example, fully reading a 4 GiB object normally makes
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

For a local Rust run:

```sh
set -a
. ./.env
set +a
cargo run -- serve
```

Useful commands are `cargo run -- init`, `cargo run -- doctor`,
`cargo run -- inspect`, and `cargo run -- gc`.

### grammers MTProto backend

Use this backend when Bot API `getFile` behavior or its public file-size limit
is unsuitable. It uses the same BotFather bot account, but also requires an
API ID and API hash from `my.telegram.org`:

```dotenv
TG2S3_TELEGRAM_BACKEND=grammers
TG2S3_TELEGRAM_API_ID=123456
TG2S3_TELEGRAM_API_HASH=replace-with-api-hash
TG2S3_GRAMMERS_CHAT_USERNAME=storage_channel
# Or use the numeric channel access hash instead of the username:
# TG2S3_GRAMMERS_CHAT_ACCESS_HASH=1234567890123456789
TG2S3_GRAMMERS_SESSION_PATH=./data/grammers.session.sqlite3
```

Configure exactly one of `TG2S3_GRAMMERS_CHAT_USERNAME` and
`TG2S3_GRAMMERS_CHAT_ACCESS_HASH`. The resolved channel must match
`TG2S3_CHAT_ID`. On the first start, tg2s3 signs the bot into MTProto and
persists the authorization session separately from `tg2s3.sqlite3`; back up
both files together and restrict the session file permissions. The bot must
be an administrator of the channel or supergroup, with message posting and
deletion available.

In grammers mode each upload block is sent as a Telegram document and reads
use MTProto range downloads. No Bot API `getFile` call or local Bot API file
cache is involved. The default chunk size is 64 MiB when
`TG2S3_CHUNK_SIZE` is omitted; set it explicitly to tune memory and Telegram
request behavior. Switching the backend does not move old messages. Existing
blocks continue to use the backend stored in their metadata, so keep the
grammers credentials available while a database contains grammers blocks.

## Cloudreve

Use the public reverse-proxy URL as the Endpoint, keep the Bucket name equal
to one of `TG2S3_INIT_BUCKETS`, enable forced path-style Endpoint, and use the
same region, Access Key, and Secret Key configured for tg2s3. For example:

```text
Endpoint: https://s3.example.com
Bucket: A
Force path-style: enabled
Region: us-east-1
```

The default CORS policy is intentionally open for browser uploads:

- origins: `*`
- methods: `GET, POST, PUT, DELETE, HEAD`
- request headers: `*`
- exposed headers: `ETag`
- preflight: `OPTIONS`
- max age: `3600`

`PutBucketCors` stores an ordered bucket override in SQLite. The first rule
matching the origin, method and all requested headers applies. An unmatched
preflight returns 403. Origins and allowed headers support one wildcard per
pattern. Deleting the override restores the environment defaults.

Set `RUST_LOG=info` to see S3 request and response status logs. Authentication
failures include the request path, Host, signed-header list, and payload hash
diagnostics without logging credentials or presigned query strings. If a
reverse proxy is used, it must preserve the original `Host` header used by
Cloudreve for SigV4 signing; do not mount tg2s3 under a URL path prefix.

### Transfer limits

`TG2S3_MAX_OBJECT_SIZE` sets the maximum size of a complete object (50 GiB by
default, configurable up to 5 TiB). Larger single PUTs and multipart objects
return `413 EntityTooLarge`. Each object is split automatically into documents
of up to `TG2S3_CHUNK_SIZE` bytes. Local Bot API and grammers configurations
accept chunk sizes above 2 GB. Choose a size your backend accepts for a single
document. Public Bot API mode requires chunks of at most 20 MiB for downloads.

`TG2S3_MAX_ACTIVE_TRANSFERS` is the global
in-flight transfer limit, shared by all clients. `TG2S3_LIMIT_WAIT_SECS`
bounds admission waiting. When the global limit is reached, the service
returns `503 SlowDown` with `Retry-After: 5`.

`TG2S3_UPLOAD_IDLE_TIMEOUT_SECS` (300 by default) limits how long PUT and
UploadPart wait for the next bytes from the S3 client. An idle request
returns `408 RequestTimeout` and releases its transfer slot. Rate limiting,
spooling, and backend writes do not count toward this wait.

`TG2S3_TELEGRAM_TIMEOUT_SECS` (300 by default) bounds inactivity during
Bot API file transfers. Each upload frame consumed by the HTTP client resets
the wait for progress. Downloads time out while waiting for headers or the
next chunk. Time spent serving a slow S3 reader is excluded. Bot API control
requests keep a total deadline per attempt.

`TG2S3_UPLOAD_RATE_BPS` and `TG2S3_DOWNLOAD_RATE_BPS` apply global
byte-per-second backpressure. A value of `0` disables that rate. Upload
throttling can return `SlowDown` if the next bounded wait exceeds
`TG2S3_LIMIT_WAIT_SECS`; download throttling applies backpressure while the
response stream is being produced.

Increasing the chunk size changes the number and size of documents while
the streaming pipe remains 1 MiB per in-flight document. When the public endpoint is behind
Cloudflare, its request-body limit still applies before tg2s3 receives the
request, so Cloudreve multipart parts must remain below that limit or use a
direct/DNS-only S3 endpoint.

## Compatibility

The implemented surface includes bucket/object CRUD, ListObjects and
ListObjectsV2, metadata, conditional requests, Range GET, CopyObject,
DeleteObjects, multipart upload, SigV4, presigned URLs, CORS, and path-style
routing. `healthz` is a liveness endpoint and `readyz` verifies SQLite
readiness. Both `/bucket` and `/bucket/` address the bucket. Additional
slashes in object keys are preserved.

Object and multipart listings support `encoding-type=url`. GET accepts the
six standard `response-*` header overrides. DeleteObjects checks each
supplied ETag independently and reports mismatches in the response XML.

PUT and UploadPart verify `Content-MD5`, signed SHA-256 payloads and one
additional checksum (CRC32, CRC32C, CRC64NVME, SHA-1 or SHA-256). Both signed
SigV4 chunks and unsigned `aws-chunked` uploads with a checksum trailer are
supported. Framing is removed as the body arrives. A bad digest, signature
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

`CopyObject` shares the source documents and preserves the recorded checksum
and part boundaries. Selecting a different checksum algorithm for that
operation is unsupported. `UploadPartCopy` can share byte ranges across
document boundaries. It reads the selected bytes to compute digests when
there is no matching stored part. Neither operation re-uploads the data.

Versioning, ACLs, tags, server-side encryption, lifecycle, Object Lock,
notifications, replication, website hosting and Select return
standard S3 `NotImplemented` responses. Unsupported subresources and versioned
deletes are rejected before any mutation, including an entire DeleteObjects
batch if any entry has a `VersionId`. Requests for unsupported encryption,
access grants, tagging, retention or non-`STANDARD` storage are rejected.

## Telegram requirements

- Rust toolchain or Docker
- A BotFather bot
- A private Telegram supergroup or channel where the bot is an administrator
- Automatic message deletion disabled in that chat

The bot needs permission to post and delete messages. Public Bot API mode
defaults to 16 MiB chunks because of the public `getFile` download limit. A
colocated local Bot API Server can be selected with
`TG2S3_LOCAL_BOT_API=true` and a custom `TG2S3_TELEGRAM_API_URL`.

The grammers backend additionally needs an API ID/API hash and a persistent
session file. It defaults to 64 MiB chunks when `TG2S3_CHUNK_SIZE` is omitted
and does not use the local Bot API cache.

## Storage boundaries and Multipart listing

The S3 HTTP adapter owns signing, headers, XML and status codes. The object
service owns write conditions, transfer limits and read leases; its SQLite
catalog serializes metadata changes. The transfer layer sees the Telegram
adapter through a byte-stream block interface, independent of HTTP/S3.

Multipart lists use S3 markers. Active uploads sort by object key and then by
initiation time; same-key/same-time IDs break ties. Replay both returned
markers when an upload ends a page. A new upload ID retains its cursor
position if that upload completes or is aborted after a page is read. If a
marker belongs to a now-removed legacy upload, restart the listing to avoid
skipping its remaining same-key uploads. Lists are not a snapshot across
requests. AWS compatibility is limited to the operations this service
implements; directory buckets and S3 versioning are not implemented.

## Database migrations

Migration files are kept in the repository-level `migrations/` directory and
are embedded into the binary by SQLx. Production migrations are forward-only;
back up the SQLite volume before upgrading. Existing databases created by
older tg2s3 versions are adopted by the baseline migration without deleting
objects or Telegram references. The grammers authorization session is a
separate SQLite file and is not part of SQLx migrations.

The range-read migration replaces duplicate listing and ordinal indexes with
an offset index and adds indexes for upload recovery. SQLite can reuse freed
pages without shrinking the database file on disk.

The S3 manifest migration preserves existing documents and converts each
stored CORS override into a single rule. Older objects remain readable.
Checksums and original multipart boundaries that were never recorded
cannot be recovered from the catalog. Older multipart objects still support
byte ranges and return `NotImplemented` for `partNumber`.

## Telegram cleanup caveat

Deleting or overwriting an object commits the metadata change and queues
unreferenced blocks in one SQLite transaction. A single worker wakes on
release, skips blocks held by downloads and retries failed deletions on a
timer. Bot API messages that are past the 48-hour deletion window are marked
as orphans. The worker leaves the separate local Bot API data volume alone.

With the server stopped, `tg2s3 inspect` reports SQLite integrity, bucket
count, uncertain sends, pending and orphaned blocks, the earliest scheduled
GC attempt (if any) and retained upload spool bytes. Inspection requires an
existing catalog and leaves the data directory unchanged. If SQLite has a
nonempty write-ahead log, inspection uses temporary disk space for a copy
of the catalog and log so SQLite can read the latest committed state.

### Unknown writes and recovery

Startup recovers interrupted ordinary PUTs and queues confirmed blocks left
unattached by interrupted part uploads. Completed parts of resumable
multipart uploads retain their seven-day lifetime.
Unknown Telegram sends remain available for investigation.

An identical multipart completion can repeat its original result for the
same path, upload ID, ordered parts and conditions. The receipt records that
the operation completed, not that the key still points to that object. The
GC job expires these receipts after seven days.

Each Telegram send starts with a durable record of an unknown outcome.
The catalog removes it atomically when adopting the message, or after a
confirmed remote cleanup. A lost response, cancelled request or crash can
leave this record for investigation. This does not mean the send failed or
succeeded. The service does not replay that Telegram send automatically.
`inspect` shows the count when the server is stopped; operators can use the
attempt ID (document name `tg2s3-<attempt-id>.part`) and the recorded chat/backend
to investigate. Retain the catalog and Telegram identity together.

A catalog binds to the verified numeric bot and chat identities; rotating a
token for the same bot is allowed. Before adopting a legacy catalog with
stored blocks, independently confirm its original bot and chat, then run
once with `--adopt-legacy-storage` (or `TG2S3_ADOPT_LEGACY_STORAGE=true`).
tg2s3 refuses mixed-chat legacy data and will not rebind an owned catalog.

The storage-core migrations are forward-only. Test them on a copy. Before
admitting writes to the upgraded catalog, rolling back means restoring the
previous binary and its pre-migration database backup. After admitting writes,
do not restore that backup without reconciling new writes; stop writes and
prefer fixing forward. Do not run both binaries against the same storage.
