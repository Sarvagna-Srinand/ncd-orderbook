#!/bin/sh
# One-command burst:  ADMIN_KEY=<key> ./burst.sh <BASE_URL> [flags]
# Example:            ADMIN_KEY=dev-admin-key ./burst.sh http://localhost:8080
# Flags go before the URL is not required: `./burst.sh <BASE_URL> -clients 5000 -c 2000` also works.
set -eu
if [ $# -lt 1 ]; then
  echo "usage: ADMIN_KEY=<key> ./burst.sh <BASE_URL> [-clients N] [-c N] [-quota N]" >&2
  exit 2
fi
URL="$1"; shift
: "${ADMIN_KEY:?set ADMIN_KEY to the admin key of the target service}"
cd "$(dirname "$0")"
ulimit -n 65536 2>/dev/null || ulimit -n "$(ulimit -Hn)" 2>/dev/null || true
if command -v go >/dev/null 2>&1; then
  exec go run ./cmd/burst "$@" "$URL"
fi
# No Go: run the burst image. On Windows (Git Bash) MSYS_NO_PATHCONV stops the
# shell rewriting "/burst" into "C:/Program Files/Git/burst". --network host lets
# the container reach the host's localhost; Docker Desktop supports it from 4.34
# (on by default in 4.100). On older versions use the compose profile instead:
#   docker compose --profile burst run --rm burst
export MSYS_NO_PATHCONV=1
exec docker run --rm --network host -e ADMIN_KEY --ulimit nofile=65536:65536 \
  --entrypoint /burst "$(docker build -q .)" "$@" "$URL"
