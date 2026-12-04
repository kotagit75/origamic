<div align="center">
    <h1>Origamic</h1>
    <p>
        <a href="https://github.com/kotagit75/origamic/actions/workflows/test.yaml"><img src="https://github.com/kotagit75/origamic/actions/workflows/test.yaml/badge.svg" alt="Test"></a>
        <a href="https://github.com/kotagit75/origamic/actions/workflows/lint.yaml"><img src="https://github.com/kotagit75/origamic/actions/workflows/lint.yaml/badge.svg" alt="Lint"></a>
        <a href="https://crates.io/crates/origamic"><img src="https://img.shields.io/crates/v/origamic.svg" alt="Crates.io"></a>
        <a href="https://docs.rs/origamic"><img src="https://docs.rs/origamic/badge.svg" alt="Docs.rs"></a>
        <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License"></a>
    </p>
</div>

Origamic is a P2P overlay network library built in Rust.
By combining Ed25519 public key-based routing with a gossip engine using epidemic broadcast, it helps build flexible and robust networks.

## ✨ Why Origamic?

Origamic was built to decouple application logic from physical network constraints. 
By utilizing **32-byte Ed25519 public keys as node addresses**, it ensures that as long as you know a peer's public key, continuous communication is possible—even if their physical IP address changes or they move across different networks.

## 🌱 Features
- 🔁 **Recursive Overlay Network**: Deploy virtual networks using any communication stream (TCP, WebSocket, or **Origamic itself**) as a foundation.
- 🌐 **Virtual Stream Multiplexing**: Build and multiplex multiple TCP-like bidirectional virtual stream communications simultaneously on top of a single-shot gossip message network.
- 🔐 **Secure Design**: Verify the authenticity of all messages using addresses and digital signatures based on Ed25519 key pairs. The network is securely isolated by UUIDs.

## 💡 Use Cases

Origamic is designed to be simpler and more focused than monolithic frameworks like `rust-libp2p`. It is ideal for developers looking to build:
- 🥞 **Custom Multi-layered Virtual Networks**: Easily nesting routing and encryption layers on top of existing streams.
- 📡 **IP-Agnostic P2P Communication**: Establishing continuous communication between devices (like IoT) that sit behind NATs, by routing messages through the gossip network relying solely on public keys.
- 🌍 **Serverless P2P Systems**: Building purely decentralized networks that operate autonomously without relying on any central authority, making them resilient to single points of failure.

## 🏗️ Architecture

Origamic abstracts complex routing and provides your application with a familiar bidirectional stream. You can flexibly stack layers (like Noise encryption) via the `Factory` trait.

```text
┌──────────────────┐
│   Application    │
└────────┬─────────┘
         │ Bidirectional streams
┌────────▼─────────┐
│  Overlay Layer   │ ── Virtual stream multiplexing and routing
└────────┬─────────┘
         │
┌────────▼─────────┐
│   Gossip Layer   │ ── Signature verification, deduplication, relay, and peer discovery
└────────┬─────────┘
         │
┌────────┬─────────┐
│ Transport Layer  │ ── Communication infrastructure such as TCP and Noise (Factory)
└────────┬─────────┘
         │
┌────────▼─────────┐
│ Physical Network │
└──────────────────┘
```

For detailed design philosophy and security boundaries, see [ARCHITECTURE.md](docs/concepts/architecture.md).

## 🚀 Get Started
Please enable the origamic crate:
```bash
cargo add origamic
cargo add tokio --features full
```

## 🧩 Example

A basic echo server with Origamic.

```rust
use origamic::prelude::*;
use tokio::io;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let context = NetworkBuilder::new(TcpFactory::listening("127.0.0.1:8080".parse()?))
        .overlay(|b| b.omni())
        .build()
        .await?;

    println!("Server is running on {}", context.address());

    let mut listener = context.listen();
    while let Ok((stream, addr)) = listener.accept().await {
        println!("Accepted connection from {}", addr);
        tokio::spawn(async move {
            let (mut reader, mut writer) = io::split(stream);
            let _ = io::copy(&mut reader, &mut writer).await;
        });
    }

    Ok(())
}
```

And connecting to it is just as simple, using the server's public key (`OverlayAddress`) instead of an IP address:

```rust
let stream = context.connect(server_overlay_address).await?;
```

### Stacking Layers

Since all layers implement the `Factory` trait, you can smoothly combine networks.
For example, you can do: overlay network -> ordering layer -> encryption layer -> overlay network:

```rust
let context = NetworkBuilder::new(TcpFactory::listening("127.0.0.1:8080".parse()?))
        .overlay(|b| b.omni())
        .ordering()
        .noise(NoiseIdentity::generate()?)
        .overlay_discovery(|b| b.omni())
        .build()
        .await?;
```

There are other examples as well.
- [Client](examples/example-client)
- [Server](examples/example-server)
- [HTTP Client](examples/example-http-client)
- [HTTP Server](examples/example-http-server)
- [Noise Client](examples/example-noise-client)
- [Noise Server](examples/example-noise-server)

## 🧭 Roadmap

### ~v0.2.0 (Current)

- [x] Implement `OrderingFactory` to guarantee order
- [x] Implement layer construction functions in `NetworkBuilder` for each `Factory` using the Extension Trait pattern
- [x] Fix bugs in the encryption layer `NoiseFactory`
- [x] Improve documentation comments

### ~v0.3.0

- [x] Enable a more concise representation of `NetworkBuilder`
- [x] Run Noise handshake decoration concurrently so a pending handshake does not block other connections
- [x] Expand `Decorator`
- [ ] Speed up communication in `OverlayContext`
- [ ] Encode `GossipMessage` more compactly (e.g., encoding UUIDs as raw bytes)
- [ ] Implement a `Factory` for communication logging

### Future

- [ ] Check if stream IDs are randomly generated without duplication

## ⚠️ Disclaimer & Experimental Features

Origamic is currently in the experimental stage and under active development. While the core virtual stream multiplexing and routing are functional, many advanced use cases are still being verified.

**Communication Obfuscation (Encryption Layer):**
By placing an encryption layer between the overlay network and the upper application layer, it is theoretically possible to achieve a high level of communication obfuscation.

> [!CAUTION]
> This feature is extremely powerful, for both better and worse. Please give thorough consideration to your purpose of use and local laws/regulations, and operate with caution at your own risk. Furthermore, at present, **it is unverified (with no guarantees) whether this obfuscation and encryption layer implementation actually functions as expected under adversarial conditions**.

## License
This project is licensed under the [MIT License](LICENSE).
