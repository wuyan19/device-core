# DeviceCore

Shared Rust workspace for Serial Studio and DeviceRack. MIT licensed.
Extracted from wuyan19/serial-studio at 034426c533fbcc3e9ec85c28e7157d79c8724c16.
The original server paths in the history track code moved to device-service.

Use device-runtime for embedded device access (ss-core, ss-credentials, ss-device).
The optional device-service crate supplies HTTP, WS and MCP adapters. Hosts own
storage selection, policy, tool registration and shutdown.

Run `cargo test --workspace --locked` and `cargo run --locked --example loopback`.
Linux requires libudev-dev and pkg-config, with an unlocked Secret Service for vault tests.
See [device protocol](docs/device-protocol.md) and [runtime example](crates/runtime/examples/loopback.rs).
Run `node tests/split/protocol/check.mjs <path-to-ui-or-ui-rack>` against an installed client.
Consumers pin all direct dependencies to the same Git revision and commit Cargo.lock.
