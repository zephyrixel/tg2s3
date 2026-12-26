# Configuration and deployment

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

## Configuration and startup

Copy [config.example.toml](../config.example.toml) to `config.toml`, then fill
in the Telegram bot token, numeric chat ID and S3 credentials. Keep this file
readable only by the operator and the service account.

```sh
cp -n config.example.toml config.toml
# Edit config.toml before starting the service
cargo run --locked -- serve
# Or select another file
cargo run --locked -- --config /etc/tg2s3/server.toml serve
```

All commands read the same TOML file. Relative paths start in its directory.
Unknown settings cause a startup error. Restart the process after changes.
`init`, `doctor`, `inspect` and `gc --limit 100` also accept `-c PATH`.
`inspect` needs only the catalog settings, with no Telegram access. See
[cleanup and recovery](operations.md#cleanup-and-recovery) for offline GC commands.

**Upgrading from environment variables** — Stop the old service and back up
the catalog and session files before the first start. Move your settings
into TOML. tg2s3 ignores the old `.env`, `TG2S3_*` and `RUST_LOG` settings.
For a Bot API proxy, set `telegram.bot_api.proxy` explicitly. Use the original
bot, chat and data paths for the global storage. This minimal example
uses the same chat for all buckets.

```toml
[telegram]
bot_token = "replace-with-bot-token"
chat_id = -1001234567890

[s3]
access_key = "replace-with-admin-key"
secret_key = "replace-with-admin-secret"
```

### Multiple buckets

Create buckets through the S3 API. For example, with an AWS CLI profile
configured for the gateway, run the following once for a new bucket.

```sh
aws --profile tg2s3 --endpoint-url http://127.0.0.1:9000 s3api create-bucket --bucket photos
```

TOML settings select storage and access by exact bucket name. They never
create or delete buckets. A bucket deleted through S3 stays deleted after
a restart. Recreating a name applies the configured routes, credentials
and public prefixes for that name again.

```toml
# Both buckets use the same Telegram client and chat.
[stores.media]
chat_id = -1002222222222

[routes.photos]
store = "media"
packing = true

[routes."video.files"]
store = "media"

# Optional permissions for one bucket.
[buckets.photos]
access_key = "photos-client"
secret_key = "replace-with-photos-secret"
public_prefixes = ["images/", "shared/"]
public_max_age = 3600
```

- A named store inherits unspecified settings from `[telegram]`. Override
  `bot_token` to use another bot. Each independent store has a separate
  MTProto session by default. When switching chats, supply the matching
  MTProto channel selector. Switching protocols selects the new default chunk size.
- A bucket without a matching route uses the default `[telegram]` store.
  A route containing only `packing` also uses the default. To limit creation
  to named routes, omit the global `chat_id` and set it on each named store.
  Unmatched creates then return `403 AccessDenied`. An unknown store name in
  a route fails configuration validation.
- The global S3 key administers every bucket. Each bucket key sees only its
  own bucket, including in listings and copy requests. Keep the keys unique.
  Create buckets with write credentials before switching to public reads only.
  Only the global key can change [versioning](s3.md#object-versioning),
  set [Public Access Block](s3.md#ownership-and-public-access) or ownership
  controls, permanently delete specific versions, or remove a bucket with
  versioning or Public Access Block configured.
  Bucket keys can read and restore versions and manage [bucket and object
  tags](s3.md#bucket-and-object-tags) in their own bucket.
  `s3.allow_anonymous = true` permits ordinary writes and deletions for isolated
  tests. It excludes version administration, explicit versions and history
  listings and cannot be combined with keys or scoped public reads.
  `RestrictPublicBuckets` also applies in this mode. Browser POST always
  requires a signed policy.
- All buckets share the catalog, transfer limits, bandwidth, spool budget
  and GC worker.

### Changing routes and upgrading

To move new writes to another chat, configure a new named store, change
the route and restart. Keep the original store configured even when no
route currently uses it. Existing documents, pending packs and cleanup
jobs stay on their original storage. Multipart uploads keep the store
selected at initiation, including retries and UploadPartCopy. New uploads
use the new destination. Copying an old object into that destination can
require reading and uploading its bytes, including copies to the same key.

Startup rejects changes to an existing binding's bot or chat, and missing
stores with live blocks, active uploads or unknown sends. If only queued
deletes remain, a missing store blocks its own cleanup and fails `doctor`.

Old `[buckets.NAME.telegram]` and `buckets.NAME.packing` settings are
accepted as shorthand. To migrate, keep the original name and session
path in `[stores.NAME]`, set `store = "NAME"` in `[routes.NAME]` and move
the packing flag there. Keep access settings in `[buckets.NAME]`.
Avoid mixing the old and new routing forms for the same bucket.
After upgrading, existing buckets remain in the catalog. Startup no longer
creates missing buckets, including those named in legacy settings.

When upgrading an upload created before destination tracking, the migration
uses its recorded blocks and send attempts, or the previous bucket-specific
binding and then the default binding for an empty upload. An upload with
conflicting or unknown placements may be completed from its existing parts
or aborted. Start a new upload to add parts in that case.

## Catalog database

Omit `[database]` to use SQLite at `<data_dir>/tg2s3.sqlite3`. To change
the location or choose PostgreSQL, add **one** of the following blocks.
Set `backend` explicitly whenever you include the section.

### SQLite

```toml
[database]
backend = "sqlite"
path = "data/catalog.sqlite3"
```

The optional `path` is relative to the directory containing `config.toml`.
SQLite uses WAL and `synchronous=FULL`. One connection handles writes.
Up to seven connections remain available for reads while writers wait.

When upgrading from
v0.1.0, move any custom top-level `db_path` to `path` in this section,
keeping its value unchanged. The default location is unchanged.

### PostgreSQL 13+

```toml
[database]
backend = "postgres"
host = "db.example.org"
port = 5432
name = "tg2s3"
user = "tg2s3"
password = 'replace-me'
sslmode = "verify-full"
```

Only `name` and `user` are required after `backend`. The host defaults to
`localhost` and the port to `5432`. Enter the password literally, including
characters such as `@` or `%`. In a container, use a reachable database
hostname. The example Compose file does not start PostgreSQL.

If your provider supplies a connection URL, use this shorter form. URL
credentials must be percent-encoded. Mixing `url` with individual fields
causes a configuration error.

```toml
[database]
backend = "postgres"
url = "postgresql://tg2s3:password@db.example.org/tg2s3?sslmode=verify-full"
```

Create a dedicated UTF-8 database. Give the service role ownership of the
`tg2s3` schema or permission to create it. Use a direct connection or a
session pool. The gateway uses session advisory locks and up to nine
connections including the owner. One worker connection handles transactions
that share the catalog write lock. The other seven can run reads and independent
writes concurrently. Use a nearby server to minimize transaction latency.

### Switching and backups

Changing the setting selects a separate catalog. It does **not** copy data
or rebuild the index from Telegram. Stop the service before switching.
Keep one process per catalog and preserve its local data directory.
PostgreSQL stores the object index and work queues. Pending pack files
remain in `data_dir/postgres-<catalog-id>.packs`, and MTProto sessions
still use local SQLite files. Back up the catalog and local files together
while stopped. Never start two copies of a restored catalog against the
same Telegram storage.

## Docker

Set `listen = "0.0.0.0:9000"` at the top of `config.toml`. Compose mounts the
file read-only at `/app/config.toml`. Ensure the container's unprivileged
`tg2s3` account can read it. Keep `data_dir = "data"` for the persistent
`tg2s3-data` volume at `/app/data`.

```sh
docker compose up -d --build --wait
```

The `serve` command applies SQLx migrations, checks the catalog,
and verifies Telegram permissions for each configured store.

Compose publishes the S3 port on loopback by default. Set `TG2S3_BIND` in
the Compose environment to change the host binding. For example,
`TG2S3_BIND=127.0.0.1:9100` selects port 9100. The container still listens on
port 9000. To use a prebuilt image, set `TG2S3_IMAGE` and run
`docker compose up -d --no-build --wait`. See the
[quick start](../README.md#quick-start) for config file permissions.

Preserve the named volume when upgrading. Stop the service before running
a second command that opens the catalog.

```sh
docker compose stop tg2s3
docker compose run --rm tg2s3 doctor
docker compose run --rm tg2s3 inspect
docker compose up -d --wait
```

Use the same Compose project name and files for every command, including
the local Bot API overlay when enabled.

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

## MTProto backend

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

See [parallel file transfers](transfers.md#parallel-file-transfers) for MTProto connection tuning.
