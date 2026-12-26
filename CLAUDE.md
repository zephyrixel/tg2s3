# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

tg2s3 is a single-process, S3-compatible object storage service that stores object bytes as Telegram documents. SQLite (default) or PostgreSQL holds all metadata: buckets, objects, block→Telegram message references, multipart state, CORS overrides, and GC state. Rust edition 2024, minimum Rust 1.96.

## Commands

```sh
cargo build
cargo test                        # all tests; no network needed (Telegram is mocked in-process)
cargo test engine::tests          # one test module
cargo test test_name              # one test by name substring
cargo fmt
cargo clippy

# Local run with config.toml
cargo run -- serve
cargo run -- -c /etc/tg2s3/config.toml doctor

# Docker:
docker compose up -d --build
docker compose -f compose.yaml -f compose.local-bot-api.yaml up -d --build   # with local Bot API server
```

`inspect` and `gc --dry-run` read an offline snapshot. `pack flush` seals and sends eligible local packs. `pack retry`, `gc retry` and `gc ack-deleted` take the catalog lock for local operator actions. `serve` requires credentials or an explicit access policy. `src/config/file.rs` loads TOML and imports legacy settings. `src/config/routing.rs` resolves named stores and bucket routes. See `config.example.toml` for the full list. Relative paths resolve from the file's directory.

Only the S3 API creates or deletes buckets. New writes use the exact bucket route or the default Telegram store. Multipart uploads keep their original `target_storage_id` across restarts and route changes.

## Architecture

Layering (each layer only calls downward):

```
main.rs (CLI) → bootstrap::prepare() → s3/ (HTTP) → engine/ → { db/, telegram/, transfer/, packing/, limits }
```

- **`src/s3.rs` + `src/s3/`** — `protocol.rs` mounts the `s3s::S3` implementation in axum. The library handles SigV4, routing, XML, standard errors and `aws-chunked` framing. `auth.rs` supplies keys, `s3/access.rs` enforces scoped and public access, and `s3/read.rs` applies conditional reads to the pinned object.
- **`src/engine.rs` + `src/engine/`** — object operations and transfer admission. A plain PUT uses an internal upload with part number 0. The next catalog owner aborts incomplete plain PUTs and preserves resumable multipart uploads.
- **`src/transfer/`** — bounded streaming. `upload/body.rs` validates, throttles and hashes request frames. Direct known-length uploads use 1 MiB pipes. Grammers uploads known and unknown lengths in 512 KiB segments via `segments.rs`, with one global permit per RPC. Only the Bot API uses anonymous, quota-reserved files per in-flight document. `db/read.rs` selects and pins only the required blocks. The S3 handler obtains the first nonempty chunk before emitting success headers.
- **`src/packing/` + `src/db/packs/`** — opt-in durable aggregation. An active multipart upload owns its open tail until completion or abort. Full documents stream directly. A final fragment can span two pack files. Sync both before committing the remote prefix and local spans together. Wait for pack space before starting a part, and stream the tail directly if a prefix is already in flight and space runs out. The local pack directory contains acknowledged data. Only the worker sends sealed documents. Grammers can pre-upload flushed segments while appending. Rollback invalidates speculative sessions. Progress stays in memory across cooldowns and missing segments are repaired from sealed files. A stable block ID survives the atomic change to Telegram placement. Read leases protect old local snapshots. Ordinary and packed sends share `transfer/sending.rs`.
- **`block_store::DocumentReader`** — reads a half-open range of an immutable remote document. A future cache can wrap this reader using `MessageLocator` and physical byte offsets. Object selection, adjacent-span merging, pinning, download admission and throttling stay outside. Local packs are appendable and bypass this interface.
- **`src/telegram/`** — `TelegramClient` wraps two backends: `BotApiClient` (default, `bot_api.rs`) and grammers MTProto (`grammers.rs` + `session.rs`). Grammers 0.12 uses a no-retry control pool. `grammers/media.rs` shares dedicated media connections by DC for file RPCs only. `grammers/reads.rs` handles read cooldowns, and `grammers/download.rs` resolves physical ranges, refreshes document references and shares in-flight reads. Extra reads only borrow spare download slots. Storage IDs and backends are recorded per block (`TelegramBackend` in `model.rs`), so switching backends must not break reads of existing blocks. `bootstrap` verifies the active writer and all protocols needed by live blocks. A secondary protocol needed only for GC can fail independently. It must verify the same numeric bot and chat before use.
- **`src/db.rs` + `src/db/`** — SQLx with SQLite (WAL + FULL) or PostgreSQL. Keep shared queries portable using $N placeholders. PostgreSQL migrations live in `migrations/postgres/`. `publication.rs` installs ordinary PUTs directly and saves resumable multipart parts separately. The optional offline `compact` command upgrades the existing catalog and runs VACUUM. Migrations live in `migrations/` and are embedded via `sqlx::migrate!`; they are forward-only, and the baseline migration must adopt databases from older versions without data loss.
- **`src/limits.rs`** — global transfer admission (`limits.max_active_transfers` → `503 SlowDown` + `Retry-After`), max object size (`400 EntityTooLarge`), and global upload/download byte-rate throttling.

Use `RequestError` for S3 failures. The HTTP layer maps typed errors to status codes and XML.

### Cleanup / GC flow

The indexed `object_blocks` and `multipart_part_blocks` manifests own published and partial spans. `staging_upload_id` protects a confirmed upload until adoption. The `unowned_blocks` view excludes all three kinds of ownership. Only remote blocks without a local pack row enter `reclaimable_blocks`. The pack worker handles local releases. Deletion triggers insert into `gc_queue` on the last release. A part replacement checks for previously queued IDs before changing the old manifest.

`serve` runs a single GC worker. It skips pinned reads and groups deletes by storage, chat and configured deletion protocol. Rate limits persist per bot. Permanent failures stay blocked for explicit recovery. Only GC performs remote deletion. Confirmed but unusable sends are queued, while unconfirmed sends remain in `telegram_upload_attempts`. New multipart uploads persist an expiry time at creation (24 hours by default). Active uploads hold leases against expiry. Receipts last seven days.

## Tests

Tests are `#[cfg(test)]` modules next to their subject (`engine/tests.rs`, `db/tests.rs`, `s3/tests.rs`, `transfer/upload/tests.rs`). Engine/S3 tests spin up an in-process mock Telegram Bot API (an axum server on an ephemeral port) plus a `tempfile` SQLite database — tests are hermetic and don't touch the real Telegram API.

## Repo notes

- `data/` and `tmp/` contain local runtime artifacts (live SQLite DBs, grammers session, scratch files) — not source; don't commit or edit them.
- The guides in `docs/` document operational details worth knowing before changing behavior: local Bot API disk-sizing math, chunk-size defaults per backend (16 MiB Bot API / 128 MiB grammers), reverse-proxy `Host`-preservation requirement for SigV4, and the Telegram cleanup caveats.
