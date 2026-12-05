# Onboarding

## Day 0 - Environment setup and running sample code

- [ ] Cargo is installed (`cargo --version`)
- [ ] `cargo build` succeeds
- [ ] An echo server starts up on the overlay network with `cargo run -p example-server`
- [ ] (Optional) With the server running, you can communicate by running `cargo run -p example-client` in another terminal session

## Day 1 - Reading

- [architecture.md](concepts/architecture.md): Origamic architecture
- [CONTRIBUTING.md](../CONTRIBUTING.md): Development workflow

✅️ Checklist
- [ ] Can explain the features provided by `Factory` (connect/listen/address)
- [ ] Can explain how `OverlayContext` works

## Day 2 - Navigating the codebase

#### Roles of each crate

- `origamic-core`: Fundamental components of Origamic
- `origamic-noise`: Encryption layer using the Noise protocol
- `origamic-tcp`: Underlying TCP communication layer
- `origamic`: Re-exports the above crates

### Structure of origamic-core

| Path | Role |
| --- | --- |
| `stream.rs` and `factory.rs` | Defines Factory |
| `overlay/` | Factory providing the overlay network |
| `gossip/` | Provides the gossip protocol required for the overlay network |
| `ordering/` | Factory that guarantees ordering |
| `decorator/` | Generic Factory that wraps streams |
