# HydraCore 1.14.6 release notes

This build merges the sing-box-extended `v1.14.6-extended-2.7.4` baseline into
HydraCore (`hydracore-sbe-1.14.6-debug-1`) and updates the `vk_parasite` Call
transport for current VK TURN restrictions.

## Upstream and runtime updates

- Integrates sing-box `v1.14.6` and sing-box-extended `2.7.4` fixes across routing, DNS,
  TLS/Reality, uTLS (`v1.9.0-alpha.1`), XHTTP, WireGuard, Sudoku, and NaiveProxy.
- Adds autonomous VK Teams guest TURN credential minting and pending-aware disk caching
  to `vk_parasite` (allowing empty `join_links` and automatically falling back when VK
  returns `anonymous calls are disabled` errors `960`/`9005`, configurable via `vk_auth`).
- Upgrades `vk_parasite` RTP obfuscation to 24-byte WebRTC RFC 8285 header extensions
  (`abs-send-time` + `transport-wide-cc`), unified Opus audio / H.264 video stream
  mimicry, and automatic codec rotation on 31-bit timestamp wrap, while preserving unwrap
  compatibility with legacy RTP packets.
- Preserves HydraCore's managed URL-test budgets, unavailable probe recording,
  `store_selected` gate, Reality `spider_x` fallback, and runtime event sequencing.
- Adapts `libbox` connection owner lookup to upstream's removal of `UseProcFS` while
  retaining `UsePlatformConnectionOwnerFinder`, and aligns outbound groups with
  network-aware `Selected(network)` selection.

## Compatibility and assets

Transport wire version 10, client ABI 2 and the runtime identity `io.hydrabox.hydracore`
are unchanged. Use client and VPS artifacts from the same release manifest; clients older
than wire version 10 remain incompatible with wire version 10 servers.

Published releases include the Android AAR and sources, Android shared libraries,
Linux amd64 and arm64 archives, and a signed bundle manifest.

## Rollback

The previous stable release is `hydracore-sbe-1.14.3-stable-1` (and previous debug build
`hydracore-sbe-1.14.3-debug-2`) on the `v1.14.3-extended-2.7.3` baseline with the same
wire version and client ABI. Earlier release history remains in `CHANGELOG.md`.
