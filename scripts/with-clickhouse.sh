#!/usr/bin/env bash
# Runs a command against a local ClickHouse with the Spectra dev users.
#
#   scripts/with-clickhouse.sh cargo test -p spectra-backend-clickhouse --features live
#
# Uses SPECTRA_CLICKHOUSE_URL when it already answers. Otherwise starts the server from
# docker-compose.dev.yml, or, without Docker, from ClickHouse's static binary (cached under
# ${SPECTRA_CH_CACHE:-~/.cache/spectra-ch}), and stops it when the command exits.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
version="${SPECTRA_CH_VERSION:-24.8.14.39-lts}"
url="${SPECTRA_CLICKHOUSE_URL:-http://127.0.0.1:8123}"
export SPECTRA_CLICKHOUSE_URL="$url" SPECTRA_ALLOW_INSECURE_REMOTE=1

ping() { curl -fsS "$url/ping" >/dev/null 2>&1; }
wait_up() {
  for _ in $(seq 1 60); do ping && return 0; sleep 1; done
  echo "with-clickhouse: server did not answer at $url" >&2
  return 1
}

if ping; then
  exec "$@"
fi

if docker info >/dev/null 2>&1; then
  docker compose -f "$root/docker-compose.dev.yml" up -d --wait clickhouse
  trap 'docker compose -f "$root/docker-compose.dev.yml" down' EXIT
  wait_up
  "$@"
  exit
fi

cache="${SPECTRA_CH_CACHE:-$HOME/.cache/spectra-ch}/$version"
bin="$cache/clickhouse"
if [ ! -x "$bin" ]; then
  mkdir -p "$cache"
  tmp="$(mktemp -d)"
  tag="v${version}"
  curl -fsSL -o "$tmp/ch.tgz" \
    "https://github.com/ClickHouse/ClickHouse/releases/download/${tag}/clickhouse-common-static-${version%-*}-amd64.tgz"
  tar -xzf "$tmp/ch.tgz" -C "$tmp"
  find "$tmp" -type f -name clickhouse -path '*/bin/*' -exec cp {} "$bin.part" \;
  chmod +x "$bin.part" && mv "$bin.part" "$bin"
  rm -rf "$tmp"
fi

run="$(mktemp -d)"
mkdir -p "$run/users.d"
cp "$root/infra/clickhouse/users.d/spectra.xml" "$run/users.d/"
cat >"$run/config.xml" <<XML
<clickhouse>
  <logger><level>warning</level><log>$run/server.log</log><errorlog>$run/error.log</errorlog></logger>
  <http_port>8123</http_port>
  <listen_host>127.0.0.1</listen_host>
  <path>$run/data/</path>
  <tmp_path>$run/tmp/</tmp_path>
  <user_files_path>$run/user_files/</user_files_path>
  <mark_cache_size>268435456</mark_cache_size>
  <users_config>$run/users.xml</users_config>
</clickhouse>
XML
cat >"$run/users.xml" <<XML
<clickhouse>
  <profiles><default/></profiles>
  <users>
    <default><password></password><networks><ip>::/0</ip></networks><profile>default</profile><quota>default</quota></default>
  </users>
  <quotas><default/></quotas>
</clickhouse>
XML
# The server merges users.d/*.xml beside users.xml, which adds the Spectra users.
"$bin" server --config-file="$run/config.xml" >"$run/stdout.log" 2>&1 &
server=$!
trap 'kill $server 2>/dev/null; wait $server 2>/dev/null; [ -n "${SPECTRA_CH_KEEP:-}" ] || rm -rf "$run"' EXIT
wait_up
"$@"
