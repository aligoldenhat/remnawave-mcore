#!/usr/bin/env bash
# Build a static mcore binary in a Go container. Output: bin/mcore.
set -eu
root="$(cd "$(dirname "$0")" && pwd)"
mihomo="${MIHOMO_VERSION:-v1.19.31}"
mkdir -p "$root/bin" "$root/.gocache"
docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -e CGO_ENABLED=0 \
  -e GOMODCACHE=/c/mod -e GOCACHE=/c/build -v "$root:/w" -v "$root/.gocache:/c" -w /w \
  golang:1.26 sh -c "go mod edit -require=github.com/metacubex/mihomo@$mihomo && go mod tidy && go vet ./... && \
    go build -trimpath -ldflags \"-s -w -X github.com/metacubex/mihomo/constant.Version=$mihomo\" -o bin/mcore . && bin/mcore -version"
