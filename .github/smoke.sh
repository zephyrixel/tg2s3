#!/usr/bin/env bash
# Run a disposable Compose project with the example config and a Bot API stub.
set -euo pipefail
export TG2S3_IMAGE=${1:?usage: smoke.sh IMAGE}
export TG2S3_BIND=127.0.0.1:
work=$(mktemp -d)
cp compose.yaml "$work/"
compose() { docker compose -p "tg2s3-smoke-$$" -f "$work/compose.yaml" -f "$work/stub.yaml" "$@"; }
cleanup() {
  compose logs || true
  compose down -v
  rm -rf "$work"
}
trap cleanup EXIT

cat > "$work/stub.yaml" <<'YAML'
services:
  bot-api:
    image: busybox:1.37
    command: ["httpd", "-f", "-p", "8081", "-h", "/www"]
    volumes:
      - ./www:/www:ro
  tg2s3:
    depends_on: [bot-api]
    healthcheck:
      interval: 2s
YAML
mkdir -p "$work/www/botfixture"
echo '{"ok":true,"result":{"id":1}}' > "$work/www/botfixture/getMe"
echo '{"ok":true,"result":{"id":-1001234567890,"type":"supergroup","title":"fixture"}}' > "$work/www/botfixture/getChat"
echo '{"ok":true,"result":{"status":"administrator","can_delete_messages":true}}' > "$work/www/botfixture/getChatMember"
sed -e 's/^listen = .*/listen = "0.0.0.0:9000"/' \
    -e 's/^bot_token = ""/bot_token = "fixture"/' \
    -e 's/^access_key = ""/access_key = "test-access"/' \
    -e 's/^secret_key = ""/secret_key = "test-secret"/' \
    -e '/^\[telegram.bot_api\]/a endpoint = "http://bot-api:8081"' \
    config.example.toml > "$work/config.toml"
chmod 644 "$work/config.toml"
compose up --no-build --wait --wait-timeout 60
[[ $(compose exec -T tg2s3 id -u) != 0 ]]
endpoint="http://$(compose port tg2s3 9000)"
curl -fsS "$endpoint/readyz"
curl -fsS --aws-sigv4 aws:amz:us-east-1:s3 -u test-access:test-secret \
  -X PUT "$endpoint/assets"
curl -fsS --aws-sigv4 aws:amz:us-east-1:s3 -u test-access:test-secret \
  "$endpoint/" | grep -F '<Name>assets</Name>'
