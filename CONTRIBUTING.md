# Contributing to tg2s3

For a bug, include the version, installation method, Telegram backend,
S3 client and a minimal reproduction. Remove credentials, signed URLs,
chat IDs and private object names. Follow [SECURITY.md](SECURITY.md) for
vulnerabilities.

## Development

Use Rust 1.96 or newer. The test suite runs without a live Telegram account.
Keep changes focused, add regression tests for changed behavior and update
the relevant guide under [docs](docs/) when changing configuration or APIs.

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

For PostgreSQL, set `DATABASE_URL` to a disposable PostgreSQL instance
with permission to create test databases. SQLx creates an isolated database
per test. Run `cargo test --locked --lib postgres_ -- --ignored`.

For container changes, run the same smoke test as CI on Linux with Docker
Compose and curl. It creates a temporary volume and a mock Bot API.

```sh
docker build -t tg2s3:dev .
.github/smoke.sh tg2s3:dev
```

## Releasing (maintainers)

1. Update the package version, lockfile, Compose image tag and installation
   examples. Add release notes in `docs/releases/vX.Y.Z.md`.
2. Wait for CI on the target commit, then push an annotated `vX.Y.Z` tag
   for that commit. Use a new version for any changes after publication.
3. The release workflow checks the version, runs CI, publishes both Linux
   architectures to GHCR and attaches binaries, images, configuration and
   checksums to the GitHub release.
4. Verify the downloaded checksums and test the versioned image with an
   anonymous pull. On first publication, check the package visibility in GHCR.
