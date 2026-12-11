#!/usr/bin/env bash
# Build the independently scanned Cosign source closure for release publication.
set -euo pipefail
umask 077
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/publication-tools.sh
source "$root/scripts/publication-tools.sh"
workspace="$(realpath -m "${1:?new build workspace required}")"
root_patch="$root/scripts/release-cosign-security.patch"
retry_patch="$root/scripts/release-cosign-rekor-retry.patch"
printf '3480a09e4da59ac893d46673045fa9d8ff055c70740bd8def3708f7b16024af8  %s\n' "$root_patch" | sha256sum --check --strict --quiet
printf '16d0a219661092b31cff44cb7e9abb439e750bb17f9dc95831974105f4bed202  %s\n' "$retry_patch" | sha256sum --check --strict --quiet
export GOTOOLCHAIN=local GOWORK=off GOENV=off CGO_ENABLED=0 GOOS=linux GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org
unset GOFLAGS GOEXPERIMENT GOPRIVATE GONOSUMDB GONOPROXY
test "$(go env GOVERSION)" = go1.27.5
case "$(uname -s)/$(uname -m)" in
  Linux/x86_64) export GOARCH=amd64 GOAMD64=v1 ;;
  Linux/aarch64) export GOARCH=arm64 GOARM64=v8.0 ;;
  *) exit 1 ;;
esac
mkdir "$workspace"
git init -q "$workspace/src"
git -C "$workspace/src" fetch --no-tags --depth=1 https://github.com/sigstore/cosign.git refs/tags/v3.1.6:refs/tags/v3.1.6
test "$(git -C "$workspace/src" rev-parse refs/tags/v3.1.6)" = 859cd19d53aa3ad500ece5640efdc577e6243afb
git -C "$workspace/src" checkout --detach refs/tags/v3.1.6
test "$(git -C "$workspace/src" rev-parse HEAD)" = 252f10a80ba871152a12e5ee324ad1e02c85d079
test "$(git -C "$workspace/src" rev-parse 'HEAD^{tree}')" = 077de8e2ed718c86ce9b4b7a679e81e1857f3116
git -C "$workspace/src" apply --check "$root_patch" "$retry_patch"
git -C "$workspace/src" apply "$root_patch" "$retry_patch"
(cd "$workspace/src" && go build -mod=readonly -trimpath -ldflags=-w -o "$workspace/cosign" ./cmd/cosign)
verify_release_cosign "$workspace/cosign"
chmod 0555 "$workspace/cosign"
