#!/usr/bin/env bash
# Single owner of a release's SHA256SUMS.
#
# Invariant: SHA256SUMS lists every published release asset except itself,
# each with the SHA-256 of the exact uploaded bytes. Whatever produced the
# asset — the CI publish job or a later manual upload (for example a
# vendor-SDK variant) — restores the invariant through this script.
#
# Usage:
#   scripts/release-checksums.sh <version>          regenerate and upload SHA256SUMS
#   scripts/release-checksums.sh --check <version>  verify coverage and digests
set -euo pipefail

mode=regenerate
if [ "${1:-}" = "--check" ]; then
    mode=check
    shift
fi
version="${1:?usage: scripts/release-checksums.sh [--check] <version>}"
case "$version" in
    v*) ;;
    *) version="v$version" ;;
esac

cd "$(dirname "$0")/.."
scratch="$(mktemp -d)"
trap 'rm -rf -- "$scratch"' EXIT

# Every asset of the release with the digest GitHub records for its bytes,
# sorted by name and excluding SHA256SUMS itself. A missing digest (an asset
# older than digest support) is resolved by downloading that one asset.
gh api "repos/{owner}/{repo}/releases/tags/$version" \
    --jq '.assets[] | select(.name != "SHA256SUMS") | [.name, (.digest // "")] | @tsv' |
    sort > "$scratch/rows"
: > "$scratch/sums"
while IFS=$'\t' read -r name digest; do
    if [ -z "$digest" ]; then
        gh release download "$version" --pattern "$name" --dir "$scratch/download"
        digest="sha256:$(sha256sum "$scratch/download/$name" | cut -d' ' -f1)"
    fi
    printf '%s  %s\n' "${digest#sha256:}" "$name" >> "$scratch/sums"
done < "$scratch/rows"

if [ "$mode" = regenerate ]; then
    cp "$scratch/sums" SHA256SUMS
    gh release upload "$version" SHA256SUMS --clobber >/dev/null
    rm -f SHA256SUMS
fi

gh release download "$version" --pattern SHA256SUMS --dir "$scratch/current"
fail=0
while IFS=$'\t' read -r name _; do
    expected="$(awk -v n="$name" '$2 == n {print $1}' "$scratch/sums")"
    actual="$(awk -v n="$name" '$2 == n {print $1}' "$scratch/current/SHA256SUMS")"
    if [ "$actual" != "$expected" ]; then
        echo "MISMATCH $name: SHA256SUMS has ${actual:-nothing}, release has $expected" >&2
        fail=1
    fi
done < "$scratch/rows"
while IFS= read -r name; do
    if ! cut -f1 "$scratch/rows" | grep -qx "$name"; then
        echo "STALE $name: listed in SHA256SUMS but not published" >&2
        fail=1
    fi
done < <(awk '{print $2}' "$scratch/current/SHA256SUMS")

[ "$fail" = 0 ] || exit 1
echo "SHA256SUMS OK for $version: $(wc -l < "$scratch/sums") assets covered"
