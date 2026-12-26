# tg2s3

**English** · [简体中文](README.zh-CN.md)

[![CI](https://github.com/zephyrixel/tg2s3/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/zephyrixel/tg2s3/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/zephyrixel/tg2s3)](https://github.com/zephyrixel/tg2s3/releases/latest)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Use a private Telegram supergroup or channel as an S3-compatible object store.
tg2s3 runs as one Rust process. It splits objects into Telegram documents and
keeps the mapping from S3 keys to messages in [SQLite or PostgreSQL](docs/configuration.md#catalog-database). SQLite is the default.

- Use existing S3 clients with SigV4, presigned URLs, [browser POST uploads](docs/s3.md#browser-uploads), multipart uploads and range reads.
- [Keep previous versions](docs/s3.md#object-versioning) and [tag buckets or individual versions](docs/s3.md#bucket-and-object-tags).
- Assign credentials, public read prefixes and Telegram storage per bucket. [Block public access](docs/s3.md#ownership-and-public-access) through the S3 API.
- Start with the Bot API or switch to MTProto for larger documents and streaming reads.
- Optionally [pack small writes](docs/transfers.md#upload-packing) into fewer Telegram messages.

> [!IMPORTANT]
> **Back up the data directory and the catalog database.** Telegram messages alone cannot reconstruct
> the catalog. Pending packs may contain the only copy of acknowledged data.
> Objects are stored in plaintext in the chat. Encrypt sensitive files before upload.

## Quick start

You need Docker Compose, a [BotFather](https://t.me/BotFather) bot and a private
supergroup or channel. Make the bot an administrator, grant permission to post
and delete messages, and turn off automatic message deletion.

### 1. Prepare the configuration

```sh
git clone https://github.com/zephyrixel/tg2s3.git
cd tg2s3
cp -n config.example.toml config.toml
chmod 600 config.toml
```

Edit the existing fields in `config.toml`. Create the private `assets` bucket
through S3 in step 3. [Storage routes](docs/configuration.md#multiple-buckets)
select a destination for new writes without creating buckets.

| Field | Value |
| --- | --- |
| `listen` | `"0.0.0.0:9000"` inside the container |
| `telegram.bot_token` | Token from BotFather |
| `telegram.chat_id` | Numeric chat ID, including the minus sign |
| `s3.access_key` | A client identifier of your choice |
| `s3.secret_key` | A random secret, for example the output of `openssl rand -hex 32` |

### 2. Start the gateway

Compose pins a version of [the GHCR image](https://github.com/zephyrixel/tg2s3/pkgs/container/tg2s3)
and binds the host port to `127.0.0.1:9000`. On Linux, grant the container
user read access to the configuration. The following uses `setfacl` from the `acl` package.

The pinned `0.1.0` image supports the default SQLite setup. To use
versioning, tags, paginated bucket listings, access controls, browser POST, `[database]`, `[stores.NAME]` or `[routes.BUCKET]`, replace the first
command below with `docker compose build tg2s3` to build this checkout.

```sh
docker compose pull tg2s3 || docker compose build tg2s3
uid=$(docker compose run --rm --no-deps --entrypoint id tg2s3 -u)
setfacl -m "u:$uid:r" config.toml
docker compose up -d --no-build --wait
curl -fsS http://127.0.0.1:9000/readyz
```

On Docker Desktop, use the host's file sharing permissions instead of the
`uid` and `setfacl` commands. If startup fails, check `docker compose logs tg2s3`.
Keep the `tg2s3-data` volume across upgrades and run one instance per catalog.

### 3. Upload and read an object

Configure an AWS CLI profile with the S3 key pair from `config.toml` and
the region `us-east-1`. The bot token is only used by the server.

```sh
aws configure --profile tg2s3
endpoint=http://127.0.0.1:9000
aws --profile tg2s3 --endpoint-url "$endpoint" s3api create-bucket --bucket assets
printf 'hello from tg2s3\n' > hello.txt
aws --profile tg2s3 --endpoint-url "$endpoint" s3 cp hello.txt s3://assets/hello.txt
aws --profile tg2s3 --endpoint-url "$endpoint" s3 cp s3://assets/hello.txt -
```

### 4. Protect the bucket against accidental overwrites and deletions

Versioning is off by default. With the global key, enable it on a bucket
before writing more data. Existing objects retain the version ID `null`.

```sh
aws --profile tg2s3 --endpoint-url "$endpoint" s3api put-bucket-versioning \
  --bucket assets --versioning-configuration Status=Enabled
aws --profile tg2s3 --endpoint-url "$endpoint" s3api list-object-versions \
  --bucket assets --prefix hello.txt
```

Ordinary deletes now create markers. [Recover a previous version](docs/s3.md#object-versioning)
by copying it to the original key. History is kept until explicitly deleted.
Suspending versioning allows subsequent writes and deletes to replace the
`null` version permanently. Keep backups of both the catalog and the data directory.

## Other installation options

[GitHub Releases](https://github.com/zephyrixel/tg2s3/releases/latest) provides
Linux AMD64 and ARM64 binaries, Docker archives and SHA-256 checksums.
See the [installation guide](docs/installation.md) for verification and offline loading.

To build from source, install Rust 1.96 or newer. Use the same configuration
as above and keep `listen = "127.0.0.1:9000"` for a local process.

```sh
cargo build --release --locked
./target/release/tg2s3 doctor
./target/release/tg2s3 serve
```

## Documentation

| Guide | Topics |
| --- | --- |
| [Configuration](docs/configuration.md) | Multiple buckets, scoped keys, Docker, local Bot API and MTProto |
| [S3 API and clients](docs/s3.md) | Supported operations, limitations, rclone, Cloudreve, CORS and reverse proxies |
| [Transfers](docs/transfers.md) | Packing, concurrency, timeouts, disk usage and throttling |
| [Operations](docs/operations.md) | Logs, backups, upgrades, catalog maintenance, garbage collection and recovery |

Custom ACL grants, bucket policies, server-side encryption and Object Lock are unsupported.
Check [S3 compatibility](docs/s3.md#compatibility) before connecting a client.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for local checks and the release process.
Report vulnerabilities through [the security policy](SECURITY.md).

Released under the [MIT license](LICENSE).
