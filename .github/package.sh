#!/usr/bin/env bash
set -euo pipefail
image=$1
arch=$2
tag=$3
version=${tag#v}
name=tg2s3-$tag-linux-$arch

[[ $(docker image inspect --format '{{.Architecture}}' "$image") == "$arch" ]]
[[ $(docker run --rm "$image" --version) == "tg2s3 $version" ]]
work=$(mktemp -d)
container=$(docker create "$image")
trap 'docker rm -v "$container" >/dev/null; rm -rf "$work"' EXIT
mkdir -p dist "$work/$name"
docker cp "$container:/usr/local/bin/tg2s3" "$work/$name/"
cp -r README.md README.zh-CN.md CONTRIBUTING.md SECURITY.md LICENSE config.example.toml docs "$work/$name/"
tar -C "$work" -czf "dist/$name.tar.gz" "$name"
docker tag "$image" "tg2s3:$version-$arch"
docker save "tg2s3:$version-$arch" | gzip -1 > "dist/$name-docker.tar.gz"
