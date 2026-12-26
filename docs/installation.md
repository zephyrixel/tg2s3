# Installing a release

Use [GitHub Releases](https://github.com/zephyrixel/tg2s3/releases/latest)
to download a Linux binary or a prebuilt Docker archive. Choose `amd64` for
x86-64 and `arm64` for AArch64. The native binaries are built on Debian
Bookworm and require a compatible glibc and CA certificates.

## Verify a download

Run these commands in an empty directory. Set `arch` to your CPU architecture.
The Docker archive has an extra `-docker` before `.tar.gz`.

```sh
tag=v0.1.0
arch=amd64
name=tg2s3-$tag-linux-$arch
base=https://github.com/zephyrixel/tg2s3/releases/download/$tag
curl -fLO "$base/SHA256SUMS"
curl -fLO "$base/$name.tar.gz"
sha256sum --check --ignore-missing SHA256SUMS
```

Check that the archive you downloaded is listed as `OK` before unpacking it.

```sh
tar -xzf "$name.tar.gz"
cd "$name"
./tg2s3 --version
cp -n config.example.toml config.toml
chmod 600 config.toml
```

Fill in the [configuration](../README.md#quick-start). Keep the default
loopback listener. For a persistent installation, put `config.toml` and
its data directory outside the versioned release directory. Pass the file
path to every command, for example `./tg2s3 -c /srv/tg2s3/config.toml doctor`
followed by `./tg2s3 -c /srv/tg2s3/config.toml serve`.

## Load the Docker archive

Use this path when the registry is unavailable. Starting in an empty
directory with `tag`, `arch`, `name` and `base` set as above, download the
image and Compose files for the same version.

```sh
for file in SHA256SUMS "$name-docker.tar.gz" compose.yaml config.example.toml; do
  curl -fLO "$base/$file"
done
sha256sum --check --ignore-missing SHA256SUMS
```

After checking all three files, load the image and select its local tag.

```sh
docker load -i "$name-docker.tar.gz"
printf 'TG2S3_IMAGE=tg2s3:%s-%s\n' "${tag#v}" "$arch" > .env
cp -n config.example.toml config.toml
chmod 600 config.toml
```

Continue with [configuration and startup](../README.md#quick-start), skipping
the clone and pull/build commands. Run `docker compose up -d --no-build --wait`
after configuring access. The local tag in `.env` persists across restarts.

## Upgrade

Stop the running service, back up its full data directory and keep the same
Compose project name, data volume, bot and chat. Review the
[upgrade procedure](operations.md#database-migrations) before opening
an existing catalog with a newer binary.
