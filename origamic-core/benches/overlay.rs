//! In-memory overlay benchmark: ping-pong latency and one-way throughput,
//! both directly over `OverlayContext` and stacked over `OrderingFactory`.
//!
//! Run with `cargo bench -p origamic-core --bench overlay`.
//! Optional env: `BENCH_ROUNDS` (default 2000), `BENCH_MIB` (default 8).

use std::{
    collections::HashMap,
    future::Future,
    io,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

use origamic_core::{
    discovery::PeerDiscovery,
    factory::{Factory, Listener},
    ordering::factory::{OrderingFactory, OrderingFactoryExt},
    overlay::{address::Keypair, context::OverlayContext},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream},
    sync::{Mutex, mpsc},
    time::timeout,
};
use uuid::Uuid;

#[derive(Clone, Default)]
struct MemoryNetwork {
    listeners: Arc<Mutex<HashMap<u8, mpsc::Sender<(DuplexStream, u8)>>>>,
}

#[derive(Clone)]
struct MemoryFactory {
    network: MemoryNetwork,
    local_addr: u8,
}

struct MemoryListener {
    incoming: mpsc::Receiver<(DuplexStream, u8)>,
}

impl Listener for MemoryListener {
    type Stream = DuplexStream;
    type Address = u8;

    fn accept(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = io::Result<(Self::Stream, Option<Self::Address>)>> + Send + '_>>
    {
        Box::pin(async move {
            self.incoming
                .recv()
                .await
                .map(|(stream, peer)| (stream, Some(peer)))
                .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "listener closed"))
        })
    }
}

impl Factory for MemoryFactory {
    type Stream = DuplexStream;
    type Listener = MemoryListener;
    type Address = u8;

    fn connect(
        &self,
        addr: Self::Address,
    ) -> Pin<Box<dyn Future<Output = io::Result<Self::Stream>> + Send>> {
        let network = self.network.clone();
        let local_addr = self.local_addr;
        Box::pin(async move {
            let sender = network
                .listeners
                .lock()
                .await
                .get(&addr)
                .cloned()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "peer is not listening"))?;
            let (outgoing, incoming) = tokio::io::duplex(64 * 1024);
            sender
                .send((incoming, local_addr))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "peer listener closed"))?;
            Ok(outgoing)
        })
    }

    fn listen(
        &self,
        bind_addr: Option<Self::Address>,
    ) -> Pin<Box<dyn Future<Output = io::Result<Self::Listener>> + Send>> {
        let network = self.network.clone();
        Box::pin(async move {
            let addr = bind_addr
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "address required"))?;
            let (sender, incoming) = mpsc::channel(64);
            network.listeners.lock().await.insert(addr, sender);
            Ok(MemoryListener { incoming })
        })
    }

    fn address(&self) -> Option<Self::Address> {
        Some(self.local_addr)
    }
}

async fn connect_pair(
    a: &OverlayContext,
    b: &OverlayContext,
) -> (
    impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
) {
    let mut listener = b.listen();
    timeout(Duration::from_secs(10), async {
        while !a.known_peers().contains(&b.address()) || !b.known_peers().contains(&a.address()) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("peers did not discover each other");
    let mut client = a.connect(b.address()).await.unwrap();
    client.write_all(b"hi").await.unwrap();
    let (mut server, _) = timeout(Duration::from_secs(10), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut hello = [0; 2];
    server.read_exact(&mut hello).await.unwrap();
    (client, server)
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    sorted[((sorted.len() - 1) as f64 * p) as usize]
}

async fn run<C, S>(label: &str, mut client: C, mut server: S, rounds: usize, mib: usize)
where
    C: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    // Ping-pong latency with a small message.
    let echo = tokio::spawn(async move {
        let mut buf = [0u8; 64];
        for _ in 0..rounds + 100 {
            server.read_exact(&mut buf).await.unwrap();
            server.write_all(&buf).await.unwrap();
        }
        server
    });
    let msg = [7u8; 64];
    let mut buf = [0u8; 64];
    for _ in 0..100 {
        client.write_all(&msg).await.unwrap();
        client.read_exact(&mut buf).await.unwrap();
    }
    let mut samples = Vec::with_capacity(rounds);
    for _ in 0..rounds {
        let start = Instant::now();
        client.write_all(&msg).await.unwrap();
        client.read_exact(&mut buf).await.unwrap();
        samples.push(start.elapsed());
    }
    let mut server = echo.await.unwrap();
    samples.sort();
    println!(
        "{label:<18} rtt  p50 {:>9.1?}  p90 {:>9.1?}  p99 {:>9.1?}",
        percentile(&samples, 0.5),
        percentile(&samples, 0.9),
        percentile(&samples, 0.99)
    );

    // One-way throughput.
    let total = mib * 1024 * 1024;
    let sink = tokio::spawn(async move {
        let mut buf = vec![0u8; 64 * 1024];
        let mut seen = 0;
        while seen < total {
            let n = server.read(&mut buf).await.unwrap();
            assert!(n > 0, "unexpected EOF");
            seen += n;
        }
        server
    });
    let chunk = vec![0x5au8; 16 * 1024];
    let start = Instant::now();
    for _ in 0..total / chunk.len() {
        client.write_all(&chunk).await.unwrap();
    }
    let _server = sink.await.unwrap();
    let elapsed = start.elapsed();
    println!(
        "{label:<18} bulk {mib} MiB in {elapsed:.2?} = {:.1} MiB/s",
        mib as f64 / elapsed.as_secs_f64()
    );
}

async fn bench() {
    let env = |key, default| {
        std::env::var(key)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    };
    let rounds = env("BENCH_ROUNDS", 2000);
    let mib = env("BENCH_MIB", 8);

    let network = MemoryNetwork::default();
    let node = |addr: u8, peer: u8| {
        let factory = Arc::new(MemoryFactory {
            network: network.clone(),
            local_addr: addr,
        });
        async move {
            OverlayContext::try_new(
                Uuid::from_u128(9001),
                Keypair::generate(),
                factory,
                vec![peer],
            )
            .await
            .unwrap()
        }
    };
    let a = node(1, 2).await;
    let b = node(2, 1).await;

    let (client, server) = connect_pair(&a, &b).await;
    run("overlay", client, server, rounds, mib).await;

    let upper_id = Uuid::from_u128(9002);
    let upper_a = OverlayContext::try_new(
        upper_id,
        Keypair::generate(),
        Arc::new(OrderingFactory::new(a.clone())),
        vec![b.address()],
    )
    .await
    .unwrap();
    let upper_b = OverlayContext::try_new(
        upper_id,
        Keypair::generate(),
        Arc::new(OrderingFactory::new(b.clone())),
        vec![a.address()],
    )
    .await
    .unwrap();
    let (client, server) = connect_pair(&upper_a, &upper_b).await;
    // Larger bulk writes overflow the lower gossip peer queues (non-blocking
    // fanout) and fail with "message dispatch failed", so keep this small.
    run("overlay+ordering", client, server, rounds, mib.min(1)).await;
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        timeout(Duration::from_secs(300), bench())
            .await
            .expect("benchmark timed out")
    });
}
