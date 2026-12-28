#!/usr/bin/env bash

set -euo pipefail

repository_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
validator="${repository_root}/release/verify_release_version.sh"

expect_ok() {
  if ! bash "${validator}" "$@"; then
    printf 'expected success: %q\n' "$*" >&2
    exit 1
  fi
}

expect_fail() {
  if bash "${validator}" "$@"; then
    printf 'expected failure: %q\n' "$*" >&2
    exit 1
  fi
}

expect_ok v1.14.10
expect_ok v1.14.10 refs/heads/main
expect_ok v1.14.10 refs/heads/main 1.14.10
expect_ok v1.14.10-1 refs/heads/main
expect_ok v1.14.10-2 refs/heads/main 1.14.10
expect_ok v1.14.10-testing.1 refs/heads/testing
expect_ok v1.14.10-testing.12 refs/heads/testing 1.14.10
expect_ok v1.14.10-testing.1

expect_fail v1.14.10 refs/heads/testing
expect_fail v1.14.10-1 refs/heads/testing
expect_fail v1.14.10-testing.1 refs/heads/main
expect_fail v1.14.10-testing.1 refs/heads/debug
expect_fail v1.14.10 refs/heads/debug
expect_fail v1.14.10 refs/heads/release
expect_fail v1.14.10-0 refs/heads/main
expect_fail v1.14.10-01 refs/heads/main
expect_fail v1.14.10-testing.0 refs/heads/testing
expect_fail v1.14.10-testing.01 refs/heads/testing
expect_fail v1.14.10-testing. refs/heads/testing
expect_fail v1.14.10-testing-1 refs/heads/testing
expect_fail v1.14.10-rc-1 refs/heads/testing
expect_fail v1.14.10-debug-1 refs/heads/testing
expect_fail v1.14.10-stable-1 refs/heads/main
expect_fail hydracore-sbe-1.14.10 refs/heads/main
expect_fail hydracore-sbe-1.14.10-stable-1 refs/heads/main
expect_fail hydracore-sbe-1.14.10-debug-1 refs/heads/testing
expect_fail hydracore-sbe-1.14.10-debug-1 refs/heads/debug
expect_fail hydracore-sbe-1.14.10-rc-1 refs/heads/debug
expect_fail v1.14.0-extended-2.7.1-hydracore.12-debug.11 refs/heads/testing
expect_fail v1.14.11 refs/heads/main 1.14.10
expect_fail v1.14.11-1 refs/heads/main 1.14.10
expect_fail v1.14.10-testing.2 refs/heads/testing 1.14.9
expect_fail v1.14.10 refs/heads/main malformed

printf 'release version contract: ok\n'
