use std::{collections::HashMap, future::Future, io, pin::Pin, sync::Arc, time::Duration};

use origamic_core::{
    discovery::PeerDiscovery,
    factory::{Factory, Listener},
    gossip::{node::OutgoingLocalMessage, service::GossipService},
    ordering::factory::{OrderingFactory, OrderingFactoryExt},
    overlay::{builder::OverlayBuilder, context::OverlayContext},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream},
    sync::{Mutex, mpsc},
    time::timeout,
};
use uuid::Uuid;

#[derive(Clone, Default)]
struct MemoryNetwork {
    listeners: Arc<Mutex<HashMap<u8, mpsc::Sender<(DuplexStream, u8)>>>>,
    connection_counts: Arc<Mutex<HashMap<(u8, u8), usize>>>,
}

#[tokio::test]
async fn application_messages_cannot_create_overlay_streams() {
    use origamic_core::overlay::message::StreamFrame;

    let network = MemoryNetwork::default();
    let id = Uuid::from_u128(703);
    let sender = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(76)),
        vec![77],
    )
    .await
    .unwrap();
    let receiver = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(77)),
        vec![76],
    )
    .await
    .unwrap();
    let mut listener = receiver.listen();
    let frame = StreamFrame::new_init(5, b"not a session".to_vec())
        .encode()
        .unwrap();
    sender.broadcast(frame.clone()).await.unwrap();
    sender.send_to(receiver.address(), frame).await.unwrap();
    assert!(
        timeout(Duration::from_millis(500), listener.accept())
            .await
            .is_err()
    );
    let mut stream = sender.connect(receiver.address()).await.unwrap();
    stream.write_all(b"real").await.unwrap();
    let (mut accepted, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut bytes = [0; 4];
    timeout(Duration::from_secs(5), accepted.read_exact(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&bytes, b"real");
}

#[tokio::test]
async fn overlay_context_simultaneous_connects_are_independent() {
    let network = MemoryNetwork::default();
    let id = Uuid::from_u128(704);
    let a = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(78)),
        vec![79],
    )
    .await
    .unwrap();
    let b = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(79)),
        vec![78],
    )
    .await
    .unwrap();
    let mut a_listener = a.listen();
    let mut b_listener = b.listen();
    let (a_out, b_out) = tokio::join!(a.connect(b.address()), b.connect(a.address()));
    let mut a_out = a_out.unwrap();
    let mut b_out = b_out.unwrap();
    let (a_write, b_write) = tokio::join!(a_out.write_all(b"a"), b_out.write_all(b"b"));
    a_write.unwrap();
    b_write.unwrap();
    let (a_in, b_in) = tokio::join!(
        timeout(Duration::from_secs(5), a_listener.accept()),
        timeout(Duration::from_secs(5), b_listener.accept())
    );
    let (mut a_in, a_peer) = a_in.unwrap().unwrap();
    let (mut b_in, b_peer) = b_in.unwrap().unwrap();
    assert_eq!(a_peer, b.address());
    assert_eq!(b_peer, a.address());
    assert_eq!(
        timeout(Duration::from_secs(5), a_in.read_u8())
            .await
            .unwrap()
            .unwrap(),
        b'b'
    );
    assert_eq!(
        timeout(Duration::from_secs(5), b_in.read_u8())
            .await
            .unwrap()
            .unwrap(),
        b'a'
    );
}

#[tokio::test]
async fn generic_session_overlay_routes_through_relay_with_parallel_streams() {
    let network = MemoryNetwork::default();
    let id = Uuid::from_u128(700);
    let _relay = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(71)),
        vec![70, 72],
    )
    .await
    .unwrap();
    let sender = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(70)),
        vec![71],
    )
    .await
    .unwrap();
    let receiver = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(72)),
        vec![71],
    )
    .await
    .unwrap();
    let mut listener = receiver.listen();
    let mut first = sender.connect(receiver.address()).await.unwrap();
    let mut second = sender.connect(receiver.address()).await.unwrap();
    first.write_all(b"a").await.unwrap();
    second.write_all(b"b").await.unwrap();
    let mut values = Vec::new();
    for _ in 0..2 {
        let (mut stream, peer) = timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(peer, sender.address());
        values.push(
            timeout(Duration::from_secs(5), stream.read_u8())
                .await
                .unwrap()
                .unwrap(),
        );
        stream.write_all(b"r").await.unwrap();
    }
    values.sort_unstable();
    assert_eq!(values, b"ab");
    assert_eq!(
        timeout(Duration::from_secs(5), first.read_u8())
            .await
            .unwrap()
            .unwrap(),
        b'r'
    );
    assert_eq!(
        timeout(Duration::from_secs(5), second.read_u8())
            .await
            .unwrap()
            .unwrap(),
        b'r'
    );
}

#[tokio::test]
async fn overlay_context_interoperates_with_session_overlay_through_relay() {
    let network = MemoryNetwork::default();
    let id = Uuid::from_u128(501);
    let _relay = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(32)),
        vec![31, 33],
    )
    .await
    .unwrap();
    let sender = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(31)),
        vec![32],
    )
    .await
    .unwrap();
    let receiver = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(33)),
        vec![32],
    )
    .await
    .unwrap();
    let mut listener = receiver.listen();
    let mut outgoing = sender.connect(receiver.address()).await.unwrap();
    outgoing.write_all(b"request").await.unwrap();
    let (mut incoming, peer) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(peer, sender.address());
    let mut request = [0; 7];
    timeout(Duration::from_secs(5), incoming.read_exact(&mut request))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&request, b"request");
    incoming.write_all(b"response").await.unwrap();
    let mut response = [0; 8];
    timeout(Duration::from_secs(5), outgoing.read_exact(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&response, b"response");
}

#[tokio::test]
async fn session_overlay_overlay_routes_multiple_streams_from_same_peer() {
    let network = MemoryNetwork::default();
    let id = Uuid::from_u128(502);
    let a = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(41)),
        vec![42],
    )
    .await
    .unwrap();
    let b = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(42)),
        vec![41],
    )
    .await
    .unwrap();
    let mut listener = b.listen();
    let mut one = a.connect(b.address()).await.unwrap();
    let mut two = a.connect(b.address()).await.unwrap();
    one.write_all(b"1").await.unwrap();
    two.write_all(b"2").await.unwrap();
    let mut values = Vec::new();
    for _ in 0..2 {
        let (mut stream, peer) = timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(peer, a.address());
        let mut byte = [0];
        timeout(Duration::from_secs(5), stream.read_exact(&mut byte))
            .await
            .unwrap()
            .unwrap();
        values.push(byte[0]);
    }
    values.sort_unstable();
    assert_eq!(values, b"12");
}

#[tokio::test]
async fn session_overlay_simultaneous_connects_route_independently() {
    let network = MemoryNetwork::default();
    let id = Uuid::from_u128(508);
    let a = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(91)),
        vec![92],
    )
    .await
    .unwrap();
    let b = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(92)),
        vec![91],
    )
    .await
    .unwrap();
    let mut a_listener = a.listen();
    let mut b_listener = b.listen();
    let (a_stream, b_stream) = tokio::join!(a.connect(b.address()), b.connect(a.address()));
    let mut a_stream = a_stream.unwrap();
    let mut b_stream = b_stream.unwrap();
    let (first, second) = tokio::join!(a_stream.write_all(b"a"), b_stream.write_all(b"b"));
    first.unwrap();
    second.unwrap();
    let (a_accept, b_accept) = tokio::join!(
        timeout(Duration::from_secs(5), a_listener.accept()),
        timeout(Duration::from_secs(5), b_listener.accept())
    );
    let (mut a_in, a_peer) = a_accept.unwrap().unwrap();
    let (mut b_in, b_peer) = b_accept.unwrap().unwrap();
    assert_eq!(a_peer, b.address());
    assert_eq!(b_peer, a.address());
    let mut a_data = [0];
    let mut b_data = [0];
    timeout(Duration::from_secs(5), async {
        a_in.read_exact(&mut a_data).await.unwrap();
        b_in.read_exact(&mut b_data).await.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(a_data, *b"b");
    assert_eq!(b_data, *b"a");
}

#[tokio::test]
async fn session_overlay_ignores_messages_from_other_networks() {
    let network = MemoryNetwork::default();
    let a = OverlayContext::try_new(
        Uuid::from_u128(509),
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(93)),
        vec![94],
    )
    .await
    .unwrap();
    let b = OverlayContext::try_new(
        Uuid::from_u128(510),
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(94)),
        vec![93],
    )
    .await
    .unwrap();
    let mut listener = b.listen();
    let mut stream = a.connect(b.address()).await.unwrap();
    stream.write_all(b"other network").await.unwrap();
    assert!(
        timeout(Duration::from_millis(500), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn session_overlay_shutdown_delivers_data_before_remote_eof() {
    let network = MemoryNetwork::default();
    let id = Uuid::from_u128(507);
    let a = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(81)),
        vec![82],
    )
    .await
    .unwrap();
    let b = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(82)),
        vec![81],
    )
    .await
    .unwrap();
    let mut listener = b.listen();
    let mut outgoing = a.connect(b.address()).await.unwrap();
    outgoing.write_all(b"end").await.unwrap();
    let (mut incoming, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(5), outgoing.shutdown())
        .await
        .unwrap()
        .unwrap();
    let mut received = Vec::new();
    timeout(Duration::from_secs(5), incoming.read_to_end(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, b"end");
}

#[tokio::test]
async fn session_overlay_overlays_can_be_stacked_with_ordering() {
    let network = MemoryNetwork::default();
    let lower_id = Uuid::from_u128(505);
    let a = OverlayContext::try_new(
        lower_id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(71)),
        vec![72],
    )
    .await
    .unwrap();
    let b = OverlayContext::try_new(
        lower_id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(72)),
        vec![71],
    )
    .await
    .unwrap();
    let upper_id = Uuid::from_u128(506);
    let upper_a = OverlayContext::try_new(
        upper_id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(OrderingFactory::new(a.clone())),
        vec![b.address()],
    )
    .await
    .unwrap();
    let upper_b = OverlayContext::try_new(
        upper_id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(OrderingFactory::new(b.clone())),
        vec![a.address()],
    )
    .await
    .unwrap();
    let mut listener = upper_b.listen();
    timeout(Duration::from_secs(8), async {
        while !upper_a.known_peers().contains(&upper_b.address())
            || !upper_b.known_peers().contains(&upper_a.address())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("upper peers did not discover each other");
    let mut stream = upper_a.connect(upper_b.address()).await.unwrap();
    let payload = vec![0x5a; 32 * 1024];
    stream.write_all(&payload).await.unwrap();
    let (mut accepted, peer) = timeout(Duration::from_secs(10), listener.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(peer, upper_a.address());
    let mut received = vec![0; payload.len()];
    let mut offset = 0;
    while offset < received.len() {
        let count = timeout(
            Duration::from_secs(10),
            accepted.read(&mut received[offset..]),
        )
        .await
        .unwrap_or_else(|_| panic!("timed out after {offset} of {} bytes", received.len()))
        .unwrap();
        assert!(count > 0, "EOF after {offset} bytes");
        offset += count;
    }
    assert_eq!(received, payload);
    accepted.write_all(b"reply").await.unwrap();
    let mut response = [0; 5];
    timeout(Duration::from_secs(10), stream.read_exact(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&response, b"reply");
}

#[tokio::test]
async fn session_overlay_stream_and_listener_keep_overlay_alive() {
    let network = MemoryNetwork::default();
    let id = Uuid::from_u128(503);
    let a = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(51)),
        vec![52],
    )
    .await
    .unwrap();
    let b = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(52)),
        vec![51],
    )
    .await
    .unwrap();
    let mut listener = b.listen();
    let mut stream = a.connect(b.address()).await.unwrap();
    drop(a);
    drop(b);
    stream.write_all(b"alive").await.unwrap();
    let (mut accepted, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    drop(listener);
    let mut received = [0; 5];
    timeout(Duration::from_secs(5), accepted.read_exact(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&received, b"alive");
    accepted.write_all(b"ok").await.unwrap();
    let mut reply = [0; 2];
    timeout(Duration::from_secs(5), stream.read_exact(&mut reply))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&reply, b"ok");
}

impl MemoryNetwork {
    fn factory(&self, local_addr: u8) -> MemoryFactory {
        MemoryFactory {
            network: self.clone(),
            local_addr,
        }
    }

    async fn connection_count(&self, from: u8, to: u8) -> usize {
        self.connection_counts
            .lock()
            .await
            .get(&(from, to))
            .copied()
            .unwrap_or_default()
    }
}

#[derive(Clone)]
struct MemoryFactory {
    network: MemoryNetwork,
    local_addr: u8,
}

struct MemoryListener {
    incoming: mpsc::Receiver<(DuplexStream, u8)>,
}

#[derive(Clone)]
struct FailingFactory {
    inner: MemoryFactory,
    fail: Arc<tokio::sync::Notify>,
}

struct FailingListener {
    inner: MemoryListener,
    fail: Arc<tokio::sync::Notify>,
}

impl Listener for FailingListener {
    type Stream = DuplexStream;
    type Address = u8;

    fn accept(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = io::Result<(Self::Stream, Option<Self::Address>)>> + Send + '_>>
    {
        Box::pin(async move {
            tokio::select! {
                _ = self.fail.notified() => Err(io::Error::other("injected listener failure")),
                result = self.inner.accept() => result,
            }
        })
    }
}

impl Factory for FailingFactory {
    type Stream = DuplexStream;
    type Listener = FailingListener;
    type Address = u8;

    fn connect(&self, addr: u8) -> Pin<Box<dyn Future<Output = io::Result<Self::Stream>> + Send>> {
        self.inner.connect(addr)
    }

    fn listen(
        &self,
        addr: Option<u8>,
    ) -> Pin<Box<dyn Future<Output = io::Result<Self::Listener>> + Send>> {
        let listen = self.inner.listen(addr);
        let fail = self.fail.clone();
        Box::pin(async move {
            Ok(FailingListener {
                inner: listen.await?,
                fail,
            })
        })
    }

    fn address(&self) -> Option<u8> {
        self.inner.address()
    }
}

#[tokio::test]
async fn session_overlay_overlay_reports_lower_listener_failure_to_streams() {
    let network = MemoryNetwork::default();
    let fail = Arc::new(tokio::sync::Notify::new());
    let overlay = OverlayContext::try_new(
        Uuid::from_u128(504),
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(FailingFactory {
            inner: network.factory(61),
            fail: fail.clone(),
        }),
        vec![],
    )
    .await
    .unwrap();
    let mut listener = overlay.listen();
    let mut stream = overlay
        .connect(origamic_core::overlay::address::Keypair::generate().address)
        .await
        .unwrap();
    fail.notify_one();
    let mut byte = [0];
    let error = timeout(Duration::from_secs(5), stream.read(&mut byte))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(
        timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[tokio::test]
async fn generic_session_overlay_propagates_lower_listener_failure() {
    let network = MemoryNetwork::default();
    let fail = Arc::new(tokio::sync::Notify::new());
    let overlay = OverlayContext::try_new(
        Uuid::from_u128(701),
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(FailingFactory {
            inner: network.factory(73),
            fail: fail.clone(),
        }),
        vec![],
    )
    .await
    .unwrap();
    let mut listener = overlay.listen();
    let mut stream = overlay
        .connect(origamic_core::overlay::address::Keypair::generate().address)
        .await
        .unwrap();
    fail.notify_one();
    assert_eq!(
        timeout(Duration::from_secs(5), stream.read_u8())
            .await
            .unwrap()
            .unwrap_err()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(
        timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[tokio::test]
async fn generic_session_overlay_stream_and_listener_keep_service_alive() {
    let network = MemoryNetwork::default();
    let id = Uuid::from_u128(702);
    let a = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(74)),
        vec![75],
    )
    .await
    .unwrap();
    let b = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(75)),
        vec![74],
    )
    .await
    .unwrap();
    let mut listener = b.listen();
    let mut stream = a.connect(b.address()).await.unwrap();
    drop(a);
    drop(b);
    stream.write_all(b"a").await.unwrap();
    let (mut accepted, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    drop(listener);
    assert_eq!(
        timeout(Duration::from_secs(5), accepted.read_u8())
            .await
            .unwrap()
            .unwrap(),
        b'a'
    );
    accepted.write_all(b"b").await.unwrap();
    assert_eq!(
        timeout(Duration::from_secs(5), stream.read_u8())
            .await
            .unwrap()
            .unwrap(),
        b'b'
    );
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
                .map(|(stream, peer_addr)| (stream, Some(peer_addr)))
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
            *network
                .connection_counts
                .lock()
                .await
                .entry((local_addr, addr))
                .or_default() += 1;
            let (outgoing, incoming) = tokio::io::duplex(16 * 1024);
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
            let addr = bind_addr.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "memory listener requires an address",
                )
            })?;
            let (sender, incoming) = mpsc::channel(64);
            let mut listeners = network.listeners.lock().await;
            if let std::collections::hash_map::Entry::Vacant(entry) = listeners.entry(addr) {
                entry.insert(sender);
            } else {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    "memory address is already bound",
                ));
            }
            Ok(MemoryListener { incoming })
        })
    }

    fn address(&self) -> Option<Self::Address> {
        Some(self.local_addr)
    }
}

#[tokio::test]
async fn gossip_service_delivers_broadcast_and_unicast_with_metadata() {
    let network = MemoryNetwork::default();
    let id = Uuid::from_u128(511);
    let a_key = origamic_core::overlay::address::Keypair::generate();
    let b_key = origamic_core::overlay::address::Keypair::generate();
    let a_address = a_key.address;
    let b_address = b_key.address;
    let a = GossipService::start(id, a_key, Arc::new(network.factory(101)), vec![102], None)
        .await
        .unwrap();
    let mut b = GossipService::start(id, b_key, Arc::new(network.factory(102)), vec![101], None)
        .await
        .unwrap();
    let mut incoming = b.take_incoming().unwrap();
    a.outgoing
        .send(OutgoingLocalMessage::broadcast(b"broadcast".to_vec()))
        .await
        .unwrap();
    let broadcast = timeout(Duration::from_secs(5), incoming.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(broadcast.sender, a_address);
    assert_eq!(broadcast.recipient, None);
    assert_eq!(broadcast.payload, b"broadcast");
    a.outgoing
        .send(OutgoingLocalMessage::to(b_address, b"unicast".to_vec()))
        .await
        .unwrap();
    let unicast = timeout(Duration::from_secs(5), incoming.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unicast.sender, a_address);
    assert_eq!(unicast.recipient, Some(b_address));
    assert_eq!(unicast.payload, b"unicast");
}

#[tokio::test]
async fn session_overlay_failed_bind_does_not_replace_running_listener() {
    let network = MemoryNetwork::default();
    let id = Uuid::from_u128(512);
    let a = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(111)),
        vec![112],
    )
    .await
    .unwrap();
    let b = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(112)),
        vec![111],
    )
    .await
    .unwrap();
    let duplicate = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(112)),
        vec![],
    )
    .await;
    assert_eq!(duplicate.err().unwrap().kind(), io::ErrorKind::AddrInUse);
    let mut listener = b.listen();
    let mut stream = a.connect(b.address()).await.unwrap();
    stream.write_all(b"still listening").await.unwrap();
    let (mut accepted, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut data = [0; 15];
    timeout(Duration::from_secs(5), accepted.read_exact(&mut data))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&data, b"still listening");
}

#[tokio::test]
async fn overlay_context_reconnects_to_session_overlay_after_shutdown() {
    let network = MemoryNetwork::default();
    let id = Uuid::from_u128(513);
    let sender = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(121)),
        vec![122],
    )
    .await
    .unwrap();
    let receiver = OverlayContext::try_new(
        id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(122)),
        vec![121],
    )
    .await
    .unwrap();
    let mut listener = receiver.listen();
    for data in [b"first".as_slice(), b"second".as_slice()] {
        let mut outgoing = sender.connect(receiver.address()).await.unwrap();
        outgoing.write_all(data).await.unwrap();
        let (mut incoming, peer) = timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(peer, sender.address());
        timeout(Duration::from_secs(5), outgoing.shutdown())
            .await
            .unwrap()
            .unwrap();
        let mut received = Vec::new();
        timeout(Duration::from_secs(5), incoming.read_to_end(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received, data);
    }
}

#[tokio::test]
async fn reuses_peer_connection_for_multiple_stream_frames() {
    let network = MemoryNetwork::default();
    let network_id = Uuid::from_u128(40);
    let sender = OverlayContext::try_new(
        network_id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(4)),
        vec![5],
    )
    .await
    .unwrap();
    let receiver = OverlayContext::try_new(
        network_id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(5)),
        vec![4],
    )
    .await
    .unwrap();

    timeout(Duration::from_secs(5), async {
        while !sender.known_peers().contains(&receiver.address())
            || !receiver.known_peers().contains(&sender.address())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("overlay peers were not discovered");

    let mut receiver_listener = receiver.listen();
    let mut outbound = sender.connect(receiver.address()).await.unwrap();
    outbound.write_all(b"first").await.unwrap();
    let (mut inbound, _) = timeout(Duration::from_secs(5), receiver_listener.accept())
        .await
        .expect("incoming stream timed out")
        .unwrap();
    let mut first = [0; 5];
    timeout(Duration::from_secs(5), inbound.read_exact(&mut first))
        .await
        .expect("first stream frame timed out")
        .unwrap();
    assert_eq!(&first, b"first");

    let connections_after_first = network.connection_count(4, 5).await;
    outbound.write_all(b"second").await.unwrap();
    let mut second = [0; 6];
    timeout(Duration::from_secs(5), inbound.read_exact(&mut second))
        .await
        .expect("second stream frame timed out")
        .unwrap();
    assert_eq!(&second, b"second");
    assert_eq!(
        network.connection_count(4, 5).await,
        connections_after_first,
        "the second message should reuse the established peer connection"
    );
}

#[tokio::test]
async fn virtual_streams_route_through_an_intermediate_overlay_node() {
    let network = MemoryNetwork::default();
    let network_id = Uuid::from_u128(42);

    let _relay = OverlayContext::try_new(
        network_id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(2)),
        vec![1, 3],
    )
    .await
    .unwrap();
    let sender = OverlayContext::try_new(
        network_id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(1)),
        vec![2],
    )
    .await
    .unwrap();
    let receiver = OverlayContext::try_new(
        network_id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(3)),
        vec![2],
    )
    .await
    .unwrap();
    let mut receiver_listener = receiver.listen();

    let mut outbound = timeout(Duration::from_secs(5), sender.connect(receiver.address()))
        .await
        .expect("overlay connect timed out")
        .unwrap();
    let payload = b"routed through gossip";
    outbound.write_all(payload).await.unwrap();

    let (mut inbound, peer) = timeout(Duration::from_secs(5), receiver_listener.accept())
        .await
        .expect("incoming stream timed out")
        .unwrap();
    assert_eq!(peer, sender.address());

    let mut received = vec![0; payload.len()];
    timeout(Duration::from_secs(5), inbound.read_exact(&mut received))
        .await
        .expect("stream read timed out")
        .unwrap();
    assert_eq!(received, payload);

    inbound.write_all(b"relay reply").await.unwrap();
    let mut reply = [0; 11];
    timeout(Duration::from_secs(5), outbound.read_exact(&mut reply))
        .await
        .expect("reply timed out")
        .unwrap();
    assert_eq!(&reply, b"relay reply");
}

#[tokio::test]
async fn ordering_factory_carries_large_upper_overlay_streams_over_a_lower_overlay() {
    let network = MemoryNetwork::default();
    let lower_network_id = Uuid::from_u128(200);
    let lower_a = OverlayContext::try_new(
        lower_network_id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(21)),
        vec![22],
    )
    .await
    .unwrap();
    let lower_b = OverlayContext::try_new(
        lower_network_id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(22)),
        vec![21],
    )
    .await
    .unwrap();

    timeout(Duration::from_secs(5), async {
        while !lower_a.known_peers().contains(&lower_b.address())
            || !lower_b.known_peers().contains(&lower_a.address())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("lower overlay peers were not discovered");

    let upper_network_id = Uuid::from_u128(201);
    let lower_factory_a = Arc::new(OrderingFactory::new(lower_a.clone()));
    let lower_factory_b = Arc::new(OrderingFactory::new(lower_b.clone()));
    assert!(lower_factory_a.known_peers().contains(&lower_b.address()));
    assert!(lower_factory_b.known_peers().contains(&lower_a.address()));
    let upper_a = OverlayBuilder::new()
        .network_id(upper_network_id)
        .peer_discovery(lower_factory_a.clone())
        .lower_factory(lower_factory_a)
        .build()
        .await
        .unwrap();
    let upper_b = OverlayBuilder::new()
        .network_id(upper_network_id)
        .peer_discovery(lower_factory_b.clone())
        .lower_factory(lower_factory_b)
        .build()
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        while !upper_a.known_peers().contains(&upper_b.address())
            || !upper_b.known_peers().contains(&upper_a.address())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("upper peers were not discovered through OrderingFactory");
    let mut upper_b_listener = upper_b.listen();

    let mut sender = timeout(Duration::from_secs(5), upper_a.connect(upper_b.address()))
        .await
        .expect("upper connect timed out")
        .unwrap();
    let payload = vec![0x5a; 32 * 1024];
    sender.write_all(&payload).await.unwrap();

    let (mut receiver, _) = timeout(Duration::from_secs(5), upper_b_listener.accept())
        .await
        .expect("upper accept timed out")
        .unwrap();
    let mut received = vec![0; payload.len()];
    timeout(Duration::from_secs(10), receiver.read_exact(&mut received))
        .await
        .expect("ordering large-payload read timed out")
        .unwrap();
    assert_eq!(received, payload);
}

#[tokio::test]
async fn upper_overlay_learns_lower_overlay_peer_from_accepted_stream() {
    let network = MemoryNetwork::default();
    let lower_network_id = Uuid::from_u128(100);
    let lower_a = OverlayContext::try_new(
        lower_network_id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(10)),
        vec![11],
    )
    .await
    .unwrap();
    let lower_b = OverlayContext::try_new(
        lower_network_id,
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(11)),
        vec![10],
    )
    .await
    .unwrap();

    timeout(Duration::from_secs(5), async {
        while !lower_a.known_peers().contains(&lower_b.address())
            || !lower_b.known_peers().contains(&lower_a.address())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("lower overlays did not discover each other's identities");

    let upper_network_id = Uuid::from_u128(101);
    let upper_a = OverlayBuilder::new()
        .network_id(upper_network_id)
        .peer_discovery(Arc::new(lower_a.clone()))
        .lower_factory(Arc::new(lower_a.clone()))
        .build()
        .await
        .unwrap();
    let upper_b = OverlayBuilder::new()
        .network_id(upper_network_id)
        .peer_discovery(Arc::new(lower_b.clone()))
        .lower_factory(Arc::new(lower_b.clone()))
        .build()
        .await
        .unwrap();

    let mut upper_a_listener = upper_a.listen();
    let mut upper_b_listener = upper_b.listen();

    let mut a_to_b = timeout(Duration::from_secs(5), upper_a.connect(upper_b.address()))
        .await
        .expect("upper-layer connect timed out")
        .unwrap();
    a_to_b
        .write_all(b"initial discovered connection")
        .await
        .unwrap();

    let (mut b_inbound, _) = timeout(Duration::from_secs(5), upper_b_listener.accept())
        .await
        .expect("upper-layer inbound stream timed out")
        .unwrap();
    let mut initial = vec![0; b"initial discovered connection".len()];
    timeout(Duration::from_secs(5), b_inbound.read_exact(&mut initial))
        .await
        .expect("initial stream read timed out")
        .unwrap();
    assert_eq!(initial, b"initial discovered connection");

    let mut b_to_a = timeout(Duration::from_secs(5), upper_b.connect(upper_a.address()))
        .await
        .expect("reverse upper-layer connect timed out")
        .unwrap();
    b_to_a.write_all(b"learned peer connection").await.unwrap();

    let (mut a_inbound, _) = timeout(Duration::from_secs(5), upper_a_listener.accept())
        .await
        .expect("reverse upper-layer inbound stream timed out")
        .unwrap();
    let mut response = vec![0; b"learned peer connection".len()];
    timeout(Duration::from_secs(5), a_inbound.read_exact(&mut response))
        .await
        .expect("reverse stream read timed out")
        .unwrap();
    assert_eq!(response, b"learned peer connection");
}

#[derive(Clone)]
struct ManualDiscovery<A> {
    peers: Arc<std::sync::Mutex<Vec<A>>>,
    updates: tokio::sync::broadcast::Sender<A>,
}

impl<A: Clone> ManualDiscovery<A> {
    fn new(peers: impl IntoIterator<Item = A>) -> Self {
        let (updates, _) = tokio::sync::broadcast::channel(16);
        Self {
            peers: Arc::new(std::sync::Mutex::new(peers.into_iter().collect())),
            updates,
        }
    }

    fn add_peer(&self, peer: A)
    where
        A: PartialEq,
    {
        let mut peers = self.peers.lock().unwrap();
        if !peers.contains(&peer) {
            peers.push(peer.clone());
            let _ = self.updates.send(peer);
        }
    }
}

impl<A: Clone + Send + Sync + 'static> PeerDiscovery for ManualDiscovery<A> {
    type Address = A;

    fn known_peers(&self) -> Vec<Self::Address> {
        self.peers.lock().unwrap().clone()
    }

    fn subscribe_peers(&self) -> tokio::sync::broadcast::Receiver<Self::Address> {
        self.updates.subscribe()
    }
}

#[tokio::test]
async fn session_overlay_connects_to_peers_discovered_after_startup() {
    let network = MemoryNetwork::default();
    let mut lower_listener = network.factory(125).listen(Some(125)).await.unwrap();
    let discovery = Arc::new(ManualDiscovery::<u8>::new([]));
    let overlay = OverlayContext::try_new_with_discovery(
        Uuid::from_u128(514),
        origamic_core::overlay::address::Keypair::generate(),
        Arc::new(network.factory(124)),
        vec![],
        Some(discovery.clone()),
    )
    .await
    .unwrap();
    let accept = tokio::spawn(async move { lower_listener.accept().await });
    discovery.add_peer(125);
    timeout(Duration::from_secs(5), async {
        while !accept.is_finished() {
            overlay.broadcast(b"probe".to_vec()).await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(accept.await.unwrap().unwrap().1, Some(124));
}

#[tokio::test]
async fn upper_overlay_connects_to_peers_discovered_after_startup() {
    let network = MemoryNetwork::default();
    let mut discovered_peer_listener = network.factory(99).listen(Some(99)).await.unwrap();
    let discovery = Arc::new(ManualDiscovery::<u8>::new([]));

    let context = OverlayBuilder::new()
        .peer_discovery(discovery.clone())
        .lower_factory(Arc::new(network.factory(1)))
        .build()
        .await
        .unwrap();

    let accept_task = tokio::spawn(async move { discovered_peer_listener.accept().await });
    discovery.add_peer(99);

    timeout(Duration::from_secs(5), async {
        loop {
            context
                .broadcast(b"probe discovered peer".to_vec())
                .await
                .unwrap();
            if accept_task.is_finished() {
                let accepted = accept_task.await.unwrap().unwrap();
                assert_eq!(accepted.1, Some(1));
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("upper overlay did not connect to dynamically discovered peer");
}
