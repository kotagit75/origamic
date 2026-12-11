<img src="assets/hero.svg" alt="Origamic" width="500" >

Lightweight, composable P2P networking for Rust.

- **Composable.** Build complex communication stacks by recursively combining simple layers.
- **Lightweight.** A basic Echo server compiles into a tiny release binary of just **about 2.7MB** (measured on x86_64 Linux).
- **Virtual Stream Multiplexing.** Multiplexes multiple reliable bidirectional streams over a simple epidemic gossip broadcast network.


```rust
let context = NetworkBuilder::tcp("127.0.0.1:8080".parse()?)
        .overlay(|b| b.omni())             // Base overlay network
        .ordering()                        // Packet ordering & retransmission
        .noise(NoiseIdentity::generate()?) // Noise protocol encryption
        .overlay_discovery(|b| b.omni())   // Another nested overlay!
        .build()
        .await?;

let mut listener = context.listen();

while let Ok((stream, addr)) = listener.accept().await {
    tokio::spawn(async move {
        handle_connection(stream).await;
    });
}
```

<br clear="right" />

---

### Recursive Composition
From TCP, ordered delivery, and encryption, to the overlay network itself, every layer implements the same `Factory` trait, which produces standard `AsyncRead + AsyncWrite` streams.

You can easily nest virtual networks inside one another.

## Install

```bash
cargo add origamic
# or
cargo add --git https://github.com/kotagit75/origamic origamic
```

## Example

A basic echo server with Origamic.

```rust
use origamic::prelude::*;
use tokio::io;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let context = NetworkBuilder::tcp("127.0.0.1:8080".parse()?)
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

    Ok(())
}
```

And connecting to it is just as simple, using the server's public key (`OverlayAddress`) instead of an IP address:

```rust
let stream = context.connect(server_overlay_address).await?;
```

There are other examples as well.
- [`example-client`](examples/example-client)
- [`example-server`](examples/example-server)
- [`example-http-client`](examples/example-http-client)
- [`example-http-server`](examples/example-http-server)
- [`example-noise-client`](examples/example-noise-client)
- [`example-noise-server`](examples/example-noise-server)


### Custom

You can implement your own `Factory` and integrate it into the network stack using `.layer()`:

```rust
let context = NetworkBuilder::new(...)
        ...
        .layer(async |inner| YourOwnFactory::new(inner))
        ...
```

## Contributing

Contributions are welcome!
You can help by:
- Reporting bugs
- Proposing new features
- Improving documentation
- Adding examples or tests
- Submitting pull requests

Please read [CONTRIBUTING.md](CONTRIBUTING.md) before submitting a pull request.

## Roadmap

<details><summary>If you have any feature requests, please create an issue and let us know!</summary>

### ~v0.2.0

- [x] Implement `OrderingFactory` to guarantee order
- [x] Implement layer construction functions in `NetworkBuilder` for each `Factory` using the Extension Trait pattern
- [x] Fix bugs in the encryption layer `NoiseFactory`
- [x] Improve documentation comments

### ~v0.3.0 - Establish a highly extensible foundation (Current)

- [x] Enable a more concise representation of `NetworkBuilder`
- [x] Run Noise handshake decoration concurrently so a pending handshake does not block other connections
- [x] Expand `Decorator`　(https://github.com/kotagit75/origamic/issues/2)
- [x] Speed up communication in `OverlayContext`
- [x] Implement a `Factory` for communication logging (https://github.com/kotagit75/origamic/issues/1)
- [x] Encode `GossipMessage` more compactly (e.g., encoding UUIDs as raw bytes)
- [x] Add documentation for contributions (https://github.com/kotagit75/origamic/issues/5)

</details>

### ~v0.4.0 - Refinement and Stabilization (Developing)

- [x] Implement a `Factory` using the UDP protocol (https://github.com/kotagit75/origamic/issues/12)
- [ ] Add example code for ping-pong
- [ ] Add benchmarks

### Future

- [ ] Implement a `Factory` for NAT traversal
- [ ] Check if stream IDs are randomly generated without duplication
- [ ] Implement typed streams
- [ ] WebAssembly Support

## Experimental Status

Origamic is in an experimental stage and is currently under active development.

While core features of Origamic are functional, scalability, reliability during network failures, and security under aggressive conditions are still being verified. Do not use Origamic in production systems where security is paramount yet.

## Documents
- [CONTRIBUTING.md](CONTRIBUTING.md)
- [architecture.md](docs/concepts/architecture.md)

## License
This project is licensed under the [MIT License](LICENSE).
