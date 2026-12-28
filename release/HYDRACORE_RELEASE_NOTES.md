# HydraCore 1.14.10 testing release notes

This prerelease (`v1.14.10-testing.1`) builds on the pinned sing-box-extended
`v1.14.10-extended-2.7.6` baseline and delivers Wave 1 core hardening.

## Changes

- Replaces dual `-sbe-`/`-stable-`/`-debug-`/`-rc-` naming with clean channel tags
  (`v<X.Y.Z>` / `v<X.Y.Z>-<N>` on `main`, `v<X.Y.Z>-testing.<N>` on `testing`) and
  removes the retired `legacy_capabilities` command (`sing-box hydra capabilities`).
- Adds trusted TCP PROXY protocol v2 parsing (`proxy_protocol_trusted`) with strict
  signature, version, length, and deadline checks, plus right-to-left HTTP/gRPC
  `trusted_proxies` (`X-Forwarded-For`) support across Naive, TrustTunnel, and
  VLESS/Trojan/VMess V2Ray transports.
- Adds `WireGuardPeer.Name` attribution to inbound metadata and logs so peer traffic
  resolves consistently to `(inbound, user, source_ip)`.
- Caches native DNSCrypt (`sdns`) resolver certificates with expiry/reset handling
  and single retry on cached exchange errors, using full `int64` timestamp checks.
- Fixes `STDServerConfig` TLS hot reload to read both certificate and key files into
  locals before validating and swapping, preventing torn state on atomic rename.

## Compatibility and assets

Transport wire version 10, client ABI 2, and runtime identity `io.hydrabox.hydracore`
are unchanged. Use client and VPS artifacts from the same release manifest; clients older
than wire version 10 remain incompatible with wire version 10 servers.

Published releases include the Android AAR and sources, Android shared libraries,
Linux amd64 and arm64 archives, and a signed bundle manifest.

## Rollback

The previous release on `main` uses the same `v1.14.10-extended-2.7.6` baseline, wire
version, and client ABI. Earlier release history remains in `CHANGELOG.md`.
