# shellcheck shell=bash disable=SC2034
cosign_image=ghcr.io/sigstore/cosign/cosign@sha256:9e5c2f2edc34351160407ca3416c61855bdf9403c3c5936e0f0be7fc261611b8 # retained launcher filesystem, Cosign executable mounted separately

verify_release_cosign() {
  local expected
  case "$(uname -s)/$(uname -m)" in
    Linux/x86_64) expected=91bc93582bdcb9f1942ee56f2bc779f85f2490edd6ad00c1e4aec333b3a83664 ;;
    Linux/aarch64) expected=c4a8cc171145712f7efea5e49c989950c075c65d588970dd6adeb47d395f1026 ;;
    *) return 1 ;;
  esac
  printf '%s  %s\n' "$expected" "$1" | sha256sum --check --strict --quiet
}
