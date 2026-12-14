# HydraCore 1.14.9 release notes

This build merges the sing-box-extended `v1.14.9-extended-2.7.5` baseline into
HydraCore (`hydracore-sbe-1.14.9-debug-1`).

## Upstream and runtime updates

- Integrates sing-box `v1.14.9` (including `1.14.7` and `1.14.8`) and
  sing-box-extended `2.7.5` fixes across DNS multiplexing and TCP/TLS keepalive,
  `auto-redirect` (`rp_filter`, marks, DNS hijack cleanup), `default_interface`,
  REALITY async fallback, uTLS ALPS, OpenConnect, Cloudflared, Hysteria, Sudoku,
  and subscription parsers (XHTTP and VLESS encryption).
- Hardens TLS inbound client authentication and certificate hot-reload, external UI
  ZIP extraction, Taildrop symlink containment, and v2ray/h2mux/KCP/sniffing
  resource cleanup.
- Preserves HydraCore's `vk_parasite` Call transport, local TURN/DTLS/WireGuard
  forks, managed URL-test budgets, Reality `spider_x` fallback, and runtime event
  sequencing.
- Keeps `libbox.PlatformInterface` compatible with client ABI 2 (`hydrabox`) while
  satisfying upstream `adapter.PlatformInterface.UnderAppStore()`.

## Compatibility and assets

Transport wire version 10, client ABI 2 and the runtime identity `io.hydrabox.hydracore`
are unchanged. Use client and VPS artifacts from the same release manifest; clients older
than wire version 10 remain incompatible with wire version 10 servers.

Published releases include the Android AAR and sources, Android shared libraries,
Linux amd64 and arm64 archives, and a signed bundle manifest.

## Rollback

The previous stable release is `hydracore-sbe-1.14.6-stable-1` (and previous debug build
`hydracore-sbe-1.14.6-debug-1`) on the `v1.14.6-extended-2.7.4` baseline with the same
wire version and client ABI. Earlier release history remains in `CHANGELOG.md`.
