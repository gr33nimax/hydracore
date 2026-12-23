# HydraCore 1.14.10 release notes

This build merges the sing-box-extended `v1.14.10-extended-2.7.6` baseline into
HydraCore (`hydracore-sbe-1.14.10-debug-1`).

## Upstream and runtime updates

- Integrates sing-box `v1.14.10` and sing-box-extended `2.7.6` fixes across
  HTTP/2 and gRPC lite transports, `auto-redirect` and L3 NAT port exhaustion
  recovery, WireGuard interface/resume/listen-port recovery, OpenVPN and
  OpenConnect authentication and user routing, Tailscale shutdown and idle UDP
  cleanup, cloudflared HTTP/QUIC handling, USB/IP transfers and hotplug, DNS
  query cleanup, TLS certificate IP SANs, and route/DNS rule action validation.
- Updates `github.com/shtorm-7/rmux` to `v1.0.2`, `tailscale` to
  `extended-1.0.5`, and `sing` to `extended-1.2.4`.
- Preserves HydraCore's `vk_parasite` Call transport, local TURN/DTLS/WireGuard
  forks, issue template, contributing guide, and `HYDRACORE_BUILD_ROLE` libbox
  build tag selection (retaining `with_ccm`/`with_ocm` tag compatibility while
  upstream removed CCM and OCM services).

## Compatibility and assets

Transport wire version 10, client ABI 2 and the runtime identity `io.hydrabox.hydracore`
are unchanged. Use client and VPS artifacts from the same release manifest; clients older
than wire version 10 remain incompatible with wire version 10 servers.

Published releases include the Android AAR and sources, Android shared libraries,
Linux amd64 and arm64 archives, and a signed bundle manifest.

## Rollback

The previous stable release is `hydracore-sbe-1.14.9-stable-1` (and previous debug build
`hydracore-sbe-1.14.9-debug-1`) on the `v1.14.9-extended-2.7.5` baseline with the same
wire version and client ABI. Earlier release history remains in `CHANGELOG.md`.
