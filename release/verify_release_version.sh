#!/usr/bin/env bash

set -euo pipefail

if [[ $# -lt 1 || $# -gt 3 ]]; then
  printf 'usage: %s <version> [git-ref] [sbe-version]\n' "$0" >&2
  exit 2
fi

version="$1"
ref="${2:-}"
baseline="${3:-}"
main_pattern='^v[0-9]+\.[0-9]+\.[0-9]+(-[1-9][0-9]*)?$'
testing_pattern='^v[0-9]+\.[0-9]+\.[0-9]+-testing\.[1-9][0-9]*$'

if ! [[ "$version" =~ $main_pattern || "$version" =~ $testing_pattern ]]; then
  printf 'invalid Hydracore release version: %s\n' "$version" >&2
  exit 1
fi

if [[ -n "$baseline" ]]; then
  if ! [[ "$baseline" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    printf 'invalid SBE baseline version: %s\n' "$baseline" >&2
    exit 1
  fi
  release_baseline="${version#v}"
  release_baseline="${release_baseline%%-*}"
  if [[ "$release_baseline" != "$baseline" ]]; then
    printf 'release baseline version %s differs from pinned baseline %s\n' "$release_baseline" "$baseline" >&2
    exit 1
  fi
fi

case "$ref" in
'')
  ;;
refs/heads/testing)
  if ! [[ "$version" =~ $testing_pattern ]]; then
    printf 'testing publication requires a testing version: %s\n' "$version" >&2
    exit 1
  fi
  ;;
refs/heads/main)
  if ! [[ "$version" =~ $main_pattern ]]; then
    printf 'main publication requires a release version: %s\n' "$version" >&2
    exit 1
  fi
  ;;
*)
  printf 'unsupported release ref: %s\n' "$ref" >&2
  exit 1
  ;;
esac
