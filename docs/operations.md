# Operations and recovery

Run only one tg2s3 process per catalog and data directory. Stop the server before running
`inspect`, `doctor`, `compact`, `pack` or `gc` on the same volume. SQLite writers take an exclusive
catalog lock (`<database>.tg2s3.lock`). Offline readers share the lock.
Do not move or replace the database or lock file while it is open. Do not
share one data directory between instances using different catalog paths.
Back up your data directory and preserve each bot identity. Objects are stored
in plaintext in the configured Telegram chats.

## Request logs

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

## Database migrations

### Upgrading to bucket access controls

Back up the catalog and data directory. Startup creates the empty
`bucket_public_access` table on both SQLite and PostgreSQL. Existing
public rules keep their effect. No new TOML settings or object migration
are required. Check [public access](s3.md#ownership-and-public-access)
before exposing a new endpoint. Browser POST via the Bot API shares the
[upload spool quota](transfers.md#uploads-and-downloads).

### Upgrading to bucket and object tags

Back up the catalog and data directory before upgrading. Startup adds
`bucket_tags`, `object_tags` and a persistent owner ID. Existing objects and
in-flight uploads start without tags. No TOML change or Telegram data
transfer is required. If upgrading from a pre-versioning release, also
follow the steps below.

### Upgrading to object versioning

Stop the service and back up the database and local data directory together.
Test the upgrade on a copy first. Allow temporary space for a table rebuild
on SQLite and for PostgreSQL updates, indexes and WAL. Run `tg2s3 inspect`
before the upgrade and `tg2s3 doctor` after it. Check representative reads,
CORS rules, open multipart uploads and the version counts before resuming writes.

Both catalogs assign stable bucket IDs. Existing objects and their manifests
keep their IDs and become the only `null` versions. Versioning stays off.
Active multipart uploads retain their destination and receive a stable order
by creation time and upload ID. Unexpired completion receipts from the
previous schema survive only when their completion time is strictly later
than bucket creation. Same-second receipts cannot prove ownership and are
discarded. Before migration, the new `inspect` command reports the number
of such ambiguous live receipts. Verify the destination object before retrying a lost completion.
Orphaned packs retain their pending work and cannot accept new writes.

Restore the old binary **and the matching pre-upgrade backup** to roll back.
Preserve any post-upgrade writes separately first. An older binary cannot
interpret the upgraded catalog.

### Earlier migrations

PostgreSQL uses the migrations under `migrations/postgres/`. Stop the service
and back up both the database and local data directory before upgrading.
PostgreSQL inspection requires a database connection. The `compact` command
and the SQLite migration notes below apply only to file catalogs.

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

With [versioning enabled](s3.md#object-versioning), overwriting or deleting
a key retains its previous data. A delete marker has no data blocks.
`inspect` distinguishes visible objects, historical data, markers and blocks
shared by multiple object rows. The counts describe logical history and
sharing. They do not measure Telegram storage. `doctor` fails on inconsistent
current versions, marker manifests or GC references.

An S3 deletion takes effect at the catalog commit. Removing the last object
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

Each named store can override `telegram.cleanup_backend`. The default `original`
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

- `inspect` checks SQLite integrity and foreign keys or PostgreSQL constraint validation, plus queue and reference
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
  recovery and Telegram access. An uncheckpointed WAL requires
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
deadline stays fixed if configuration changes. After that deadline, new
UploadPart and UploadPartCopy requests return `NoSuchUpload`. You can still
abort the upload before the next cleanup pass. UploadPart, UploadPartCopy
and CompleteMultipartUpload hold a lease against automatic expiry while
active. The maintenance timer skips ordinary PUTs. Identical completion
requests can replay a receipt for seven days, even if the key changes.

Before sending each Telegram document, tg2s3 records the attempt in the catalog.
Once the message ID is confirmed, the catalog adopts the document or queues
it for cleanup. Startup aborts interrupted ordinary PUTs and queues confirmed
blocks that an interrupted upload never attached to a part. Saved multipart
parts remain resumable until expiration.

A lost response can leave an unknown send. The service preserves that record
and never automatically resends or guesses a message ID. Stop `serve` and run
`tg2s3 inspect --attempts`. Look for the listed filename in the indicated chat.
Direct uploads use `tg2s3-<attempt_id>.part` and packs use
`tg2s3-<attempt_id>.pack`. Keep the catalog and bot identity together.
