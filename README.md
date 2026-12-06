<div align="left">
    <h1>Origamic</h1>
    <p>
        <a href="https://github.com/kotagit75/origamic/actions/workflows/test.yaml"><img src="https://github.com/kotagit75/origamic/actions/workflows/test.yaml/badge.svg" alt="Test"></a>
        <a href="https://github.com/kotagit75/origamic/actions/workflows/lint.yaml"><img src="https://github.com/kotagit75/origamic/actions/workflows/lint.yaml/badge.svg" alt="Lint"></a>
        <a href="https://crates.io/crates/origamic"><img src="https://img.shields.io/crates/v/origamic.svg" alt="Crates.io"></a>
        <a href="https://docs.rs/origamic"><img src="https://docs.rs/origamic/badge.svg" alt="Docs.rs"></a>
        <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License"></a>
    </p>
</div>

Origamic is a lightweight Rust library for building P2P networks. Using a single `Factory` trait, it allows you to layer network layers together like building blocks.

- **Deep Recursion**: Use `NetworkBuilder` to recursively wrap and stack protocols.
- **Concise & Lightweight**: No strict pipelines or mandatory stream multiplexers. A basic Echo server compiles into a tiny release binary of just **about 1.9MB**.
- **Virtual Stream Multiplexing**: Multiplexes multiple reliable bidirectional streams over a simple epidemic gossip broadcast network.


<img src="assets/build_networks.png" align="right"
    alt="Build networks cleanly" width="250" >

```rust
let context = NetworkBuilder::new(TcpFactory::listening("127.0.0.1:8080".parse()?))
        .overlay(|b| b.omni())             // Base overlay network
        .ordering()                        // Packet ordering & retransmission
        .noise(NoiseIdentity::generate()?) // Noise protocol encryption
        .overlay_discovery(|b| b.omni())   // Another nested overlay!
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
```

## 🧠 Design Philosophy

Origamic is built entirely around a single core idea: Recursive Composition. From TCP, ordered delivery, and encryption, to the overlay network itself, every layer implements the same Factory trait, which produces standard AsyncRead + AsyncWrite streams. This allows virtual networks to be easily nested inside one another.

## 🏗️ Architecture

Origamic abstracts complex routing and provides your application with a familiar bidirectional stream. You can flexibly stack layers (like Noise encryption) via the `Factory` trait.

For detailed design philosophy and security boundaries, see [architecture.md](docs/concepts/architecture.md).

## 🚀 Get Started
Please enable the origamic crate:
```bash
cargo add origamic
cargo add tokio --features full
```

## 🧩 Example

### Building a Recursive P2P Stack

You can cleanly stack ordering, Noise encryption, and discovery layers on top of a TCP transport:

```rust
let context = NetworkBuilder::new(TcpFactory::listening("127.0.0.1:8080".parse()?))
        .overlay(|b| b.omni())             // Base overlay network
        .ordering()                        // Packet ordering & retransmission
        .noise(NoiseIdentity::generate()?) // Noise protocol encryption
        .overlay_discovery(|b| b.omni())   // Another nested overlay!
        .build()
        .await?;
```

Also, you can layer your own custom `Factory` on top of each other:

```rust
let context = NetworkBuilder::new(...)
        ...
        .layer(async |inner| YourOwnFactory::new(inner))
        ...
```

### Echo server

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

There are other examples as well.
- [Client](examples/example-client)
- [Server](examples/example-server)
- [HTTP Client](examples/example-http-client)
- [HTTP Server](examples/example-http-server)
- [Noise Client](examples/example-noise-client)
- [Noise Server](examples/example-noise-server)

## 🤝 Contribution

Contributions are very welcome! Please feel free to open an issue or submit a pull request. First, please take a look at [CONTRIBUTING.md](CONTRIBUTING.md).

Also, simply giving this repository a star ⭐️ is a huge encouragement for our development.

## 🧭 Roadmap

<details><summary>If you have any feature requests, please create an issue and let us know!</summary>

### ~v0.2.0

- [x] Implement `OrderingFactory` to guarantee order
- [x] Implement layer construction functions in `NetworkBuilder` for each `Factory` using the Extension Trait pattern
- [x] Fix bugs in the encryption layer `NoiseFactory`
- [x] Improve documentation comments

### ~v0.3.0 - Establish a highly extensible foundation (Current)

- [x] Enable a more concise representation of `NetworkBuilder`
- [x] Run Noise handshake decoration concurrently so a pending handshake does not block other connections
- [x] Expand `Decorator`
- [x] Speed up communication in `OverlayContext`
- [x] Implement a `Factory` for communication logging

</details>

### ~v0.4.0 - Protocol and Feature Expansion (Developing)

- [ ] Implement a `Factory` using the UDP protocol
- [ ] Implement a `Factory` for NAT traversal

### Future

- [ ] Encode `GossipMessage` more compactly (e.g., encoding UUIDs as raw bytes)
- [ ] Check if stream IDs are randomly generated without duplication
- [ ] Implement typed streams


## ⚠️ Disclaimer & Experimental Features

Origamic is currently in the experimental stage and under active development. While the core virtual stream multiplexing and routing are functional, many advanced use cases are still being verified.

**Communication Obfuscation (Encryption Layer):**
By placing an encryption layer between the overlay network and the upper application layer, it is theoretically possible to achieve a high level of communication obfuscation.

> [!CAUTION]
> This feature is extremely powerful, for both better and worse. Please give thorough consideration to your purpose of use and local laws/regulations, and operate with caution at your own risk. Furthermore, at present, **it is unverified (with no guarantees) whether this obfuscation and encryption layer implementation actually functions as expected under adversarial conditions**.

## License
This project is licensed under the [MIT License](LICENSE).
