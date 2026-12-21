//! Gossip node – the epidemic broadcast engine.
//!
//! [`GossipNode`] runs an async event loop that implements a push-based
//! epidemic broadcast protocol:
//!
//! 1. **Outgoing messages** from the local application arrive via the
//!    `local_rx` channel, are signed, deduplicated and fanned out to every
//!    currently known peer.
//! 2. **Incoming messages** from peers arrive via the `peer_rx` channel,
//!    pass signature verification and the seen-cache check, then are either
//!    relayed to other peers (TTL decrement) or delivered to the upper layer.
//! 3. **Peer Exchange (PEX)** control messages are broadcast periodically so
//!    the node's view of the network converges automatically.
//!
//! The node is spawned onto the Tokio runtime via [`GossipNode::spawn`], which
//! returns a [`GossipNodeHandle`] that the caller uses to communicate with the
//! event loop.

use bytes::Bytes;
use std::{collections::HashMap, sync::Arc};
use tokio::sync::mpsc;
use tokio_util::codec::LengthDelimitedCodec;
use uuid::Uuid;

use crate::{
    factory::Factory,
    gossip::{cache::SeenCache, peers::PeerStore},
    overlay::{
        address::{Keypair, OverlayAddress},
        message::{GossipMessage, PeerExchangePayload},
    },
};

const PEER_SEND_QUEUE_SIZE: usize = 256;

/// A message originating from the local application that should be broadcast
/// (or unicast) into the gossip network.
///
/// This is an internal type used to communicate between [`OverlayContext`](crate::overlay::context::OverlayContext)
/// and the [`GossipNode`] event loop.
#[derive(Debug)]
pub struct OutgoingLocalMessage {
    /// `None` means broadcast; `Some(addr)` means unicast to a specific peer.
    pub recipient: Option<OverlayAddress>,
    /// Raw application payload bytes.
    pub payload: Vec<u8>,
    /// Optional oneshot sender fired once the message has been queued for all
    /// known peers.
    pub done_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

impl OutgoingLocalMessage {
    /// Create a broadcast message with no specific recipient.
    pub fn broadcast(payload: Vec<u8>) -> Self {
        Self {
            recipient: None,
            payload,
            done_tx: None,
        }
    }

    /// Create a unicast message addressed to `recipient`.
    pub fn to(recipient: OverlayAddress, payload: Vec<u8>) -> Self {
        Self {
            recipient: Some(recipient),
            payload,
            done_tx: None,
        }
    }

    /// Create a unicast message with a completion notification channel.
    ///
    /// `done_tx` will be signalled once the message has been queued for all
    /// currently known peers. It does not confirm remote delivery.
    pub fn to_with_done(
        recipient: OverlayAddress,
        payload: Vec<u8>,
        done_tx: tokio::sync::oneshot::Sender<()>,
    ) -> Self {
        Self {
            recipient: Some(recipient),
            payload,
            done_tx: Some(done_tx),
        }
    }
}

/// A handle returned by [`GossipNode::spawn`] that gives the caller access to
/// the channels and shared state of the running gossip event loop.
pub struct GossipNodeHandle<F: ?Sized + Factory> {
    /// Task running the node; dropping the handle detaches the task.
    pub task: tokio::task::JoinHandle<()>,
    /// The Ed25519 public key address of this node.
    pub address: OverlayAddress,
    /// The UUID that identifies the overlay network this node belongs to.
    pub network_id: Uuid,
    /// Channel for sending outgoing messages from the local application into
    /// the gossip event loop.
    pub local_tx: mpsc::Sender<OutgoingLocalMessage>,
    /// Channel from which the upper layer (e.g. `OverlayContext`) receives
    /// gossip messages addressed to this network.
    pub upper_rx: mpsc::Receiver<GossipMessage>,
    /// Channel for injecting raw [`GossipMessage`] frames from inbound streams
    /// into the gossip event loop.
    pub peer_tx: mpsc::Sender<GossipMessage>,
    /// Shared peer address store.  The upper layer can call
    /// [`PeerStore::add_peer`] to seed the initial peer set.
    pub peer_store: PeerStore<F::Address>,
    /// Authenticated identities observed on this overlay network.
    pub overlay_peer_store: PeerStore<OverlayAddress>,
}

/// The gossip node event loop.
///
/// Callers should **not** interact with `GossipNode` directly; use
/// [`GossipNode::spawn`] and operate through the returned [`GossipNodeHandle`].
pub struct GossipNode<F: ?Sized + Factory> {
    /// UUID of the overlay network.
    pub network_id: Uuid,
    /// Ed25519 key pair used to sign outgoing messages.
    pub keypair: Arc<Keypair>,
    /// Lower-layer transport used to open outgoing connections to peers.
    pub lower_factory: Arc<F>,
    /// Set of known lower-layer peer addresses.
    pub peer_store: PeerStore<F::Address>,
    /// Authenticated identities observed on this overlay network.
    pub overlay_peer_store: PeerStore<OverlayAddress>,
    /// Deduplication cache that prevents re-processing the same message.
    pub cache: SeenCache,
    /// Receives messages from the local application via [`OutgoingLocalMessage`].
    pub local_rx: mpsc::Receiver<OutgoingLocalMessage>,
    /// Receives raw [`GossipMessage`] frames forwarded from inbound peer streams.
    pub peer_rx: mpsc::Receiver<GossipMessage>,
    /// Sends messages destined for the upper overlay layer.
    pub upper_tx: mpsc::Sender<GossipMessage>,
    /// Default TTL assigned to freshly created messages.
    pub default_ttl: u8,
    peer_senders: HashMap<F::Address, mpsc::Sender<Bytes>>,
}

impl<F: ?Sized + Factory> GossipNode<F> {
    /// Spawn a new gossip node onto the Tokio runtime.
    ///
    /// The node runs as an independent task and communicates with its owner
    /// exclusively through the channels contained in the returned
    /// [`GossipNodeHandle`]. Fanout and local delivery do not wait for full
    /// queues; rejected deliveries are logged and local fanout acknowledgement
    /// is dropped if any peer queue rejects the message.
    ///
    /// # Parameters
    ///
    /// - `network_id` – UUID identifying the overlay network.
    /// - `keypair` – Ed25519 key pair for signing outgoing messages.
    /// - `lower_factory` – transport used to connect to known peers.
    /// - `lower_peers` – seed list of peer addresses (typically the bootstrap nodes).
    /// - `advertise_addr` – the local address advertised to peers via PEX;
    ///   `None` means this node does not accept inbound connections.
    /// - `default_ttl` – number of hops a freshly created message travels.
    /// - `buffer_size` – capacity of the internal mpsc channels.
    pub fn spawn(
        network_id: Uuid,
        keypair: Keypair,
        lower_factory: Arc<F>,
        lower_peers: Vec<F::Address>,
        advertise_addr: Option<F::Address>,
        default_ttl: u8,
        buffer_size: usize,
    ) -> GossipNodeHandle<F> {
        let address = keypair.address;
        let keypair = Arc::new(keypair);

        let (local_tx, local_rx) = mpsc::channel(buffer_size);
        let (peer_tx, peer_rx) = mpsc::channel(buffer_size);
        let (upper_tx, upper_rx) = mpsc::channel(buffer_size);

        let peer_store = PeerStore::new(advertise_addr, lower_peers);
        let overlay_peer_store = PeerStore::new(Some(address), []);

        let node = Self {
            network_id,
            keypair,
            lower_factory: Arc::clone(&lower_factory),
            peer_store: peer_store.clone(),
            overlay_peer_store: overlay_peer_store.clone(),
            cache: SeenCache::with_default(),
            local_rx,
            peer_rx,
            upper_tx,
            default_ttl,
            peer_senders: HashMap::new(),
        };

        let task = tokio::spawn(node.run());

        GossipNodeHandle {
            task,
            address,
            network_id,
            local_tx,
            upper_rx,
            peer_tx,
            peer_store,
            overlay_peer_store,
        }
    }

    /// Run the gossip event loop until all senders are dropped.
    pub async fn run(mut self) {
        // Announce ourselves immediately so peers learn our address.
        self.send_peer_exchange().await;

        let mut discovery_interval = tokio::time::interval(tokio::time::Duration::from_secs(3));
        discovery_interval.tick().await;

        loop {
            if self.local_rx.is_closed()
                && self.local_rx.is_empty()
                && self.peer_rx.is_closed()
                && self.peer_rx.is_empty()
            {
                break;
            }
            tokio::select! {
                _ = discovery_interval.tick() => {
                    self.send_peer_exchange().await;
                }
                Some(local_msg) = self.local_rx.recv() => {
                    self.handle_local(local_msg).await;
                }
                Some(msg) = self.peer_rx.recv() => {
                    self.handle_peer(msg).await;
                }
                else => break,
            }
        }
    }

    /// Build and broadcast a PEX control message containing our own listen
    /// address and a random sample of known peers.
    async fn send_peer_exchange(&mut self) {
        let pex = PeerExchangePayload::new(
            self.peer_store.self_addr().cloned(),
            self.peer_store.sample_peers(10),
        );
        if let Ok(payload) = pex.encode() {
            let id = Uuid::new_v4();
            let msg = GossipMessage::new_control(
                &self.keypair.signing_key,
                self.network_id,
                self.keypair.address,
                id,
                payload,
                self.default_ttl,
            );
            self.cache.check_and_insert(&msg.id);
            self.broadcast(&msg).await;
        }
    }

    /// Handle a message originating from the local application.
    async fn handle_local(&mut self, local_msg: OutgoingLocalMessage) {
        let done_tx = local_msg.done_tx;
        let msg = self.create_signed_message(local_msg.recipient, local_msg.payload);
        self.cache.check_and_insert(&msg.id);
        self.broadcast_with_done(&msg, done_tx).await;
    }

    /// Handle a message received from a peer.
    ///
    /// Processing pipeline:
    /// 1. Verify the Ed25519 signature.
    /// 2. Deduplicate via the seen-cache.
    /// 3. If it is a control (PEX) message, update the peer store and relay.
    /// 4. Otherwise relay the message (TTL decrement) and deliver to the upper
    ///    layer if the `network_id` matches.
    async fn handle_peer(&mut self, msg: GossipMessage) {
        // 1. Signature check
        if !msg.verify() {
            return;
        }

        // 2. Deduplication
        if !self.cache.check_and_insert(&msg.id) {
            return;
        }

        if msg.network_id == self.network_id {
            self.overlay_peer_store.add_peer(msg.sender);
        }

        // 3. Control messages (PEX)
        if msg.is_control {
            if let Ok(pex) = PeerExchangePayload::<F::Address>::decode(&msg.payload) {
                if let Some(listen_addr) = pex.listen_addr {
                    self.peer_store.add_peer(listen_addr);
                }
                self.peer_store.add_peers(pex.known_peers);
            }
            // Control messages are still relayed to maintain network connectivity.
            self.maybe_relay(&msg).await;
            return;
        }

        // 4. Relay then deliver
        self.maybe_relay(&msg).await;
        self.maybe_deliver_upper(msg).await;
    }

    /// Sign and wrap `payload` into a [`GossipMessage`].
    fn create_signed_message(
        &self,
        recipient: Option<OverlayAddress>,
        payload: Vec<u8>,
    ) -> GossipMessage {
        let id = Uuid::new_v4();
        GossipMessage::new_signed(
            &self.keypair.signing_key,
            self.network_id,
            self.keypair.address,
            recipient,
            id,
            payload,
            self.default_ttl,
        )
    }

    /// Forward `msg` to all peers after decrementing its TTL, if TTL > 1.
    async fn maybe_relay(&mut self, msg: &GossipMessage) {
        if msg.ttl > 1 {
            let mut relay_msg = msg.clone();
            relay_msg.ttl -= 1;
            self.broadcast(&relay_msg).await;
        }
    }

    /// Deliver `msg` to the upper overlay layer, but only if its `network_id`
    /// matches the network this node is participating in.
    async fn maybe_deliver_upper(&self, msg: GossipMessage) {
        if msg.network_id == self.network_id {
            if let Err(error) = self.upper_tx.try_send(msg) {
                tracing::warn!(%error, "gossip upper delivery failed");
            }
        }
    }

    /// Fan out `msg` to all currently known peers (fire-and-forget).
    async fn broadcast(&mut self, msg: &GossipMessage) {
        self.broadcast_with_done(msg, None).await;
    }

    /// Fan out `msg` to all currently known peer queues.
    async fn broadcast_with_done(
        &mut self,
        msg: &GossipMessage,
        done_tx: Option<tokio::sync::oneshot::Sender<()>>,
    ) {
        let encoded = match msg.encode() {
            Ok(encoded) => encoded,
            Err(error) => {
                tracing::warn!(message_id = %msg.id, %error, "gossip message encoding failed");
                return;
            }
        };
        let bytes = Bytes::from(encoded);
        let peers = self.peer_store.get_peers();

        if peers.is_empty() {
            if let Some(tx) = done_tx {
                let _ = tx.send(());
            }
            return;
        }

        // A stalled or dead peer must not fail delivery to healthy ones: the
        // acknowledgement requires at least one accepting peer queue.
        let mut success = false;
        for peer in peers {
            match self.peer_sender(&peer).try_send(bytes.clone()) {
                Ok(()) => success = true,
                Err(error) => {
                    tracing::warn!(?peer, message_id = %msg.id, %error, "gossip fanout rejected");
                }
            }
        }
        if success && let Some(tx) = done_tx {
            let _ = tx.send(());
        }
    }

    fn peer_sender(&mut self, peer_addr: &F::Address) -> mpsc::Sender<Bytes> {
        if let Some(sender) = self.peer_senders.get(peer_addr)
            && !sender.is_closed()
        {
            return sender.clone();
        }

        let sender = spawn_peer_sender(self.lower_factory.clone(), peer_addr.clone());
        self.peer_senders.insert(peer_addr.clone(), sender.clone());
        sender
    }
}

fn spawn_peer_sender<F: ?Sized + Factory>(
    factory: Arc<F>,
    peer_addr: F::Address,
) -> mpsc::Sender<Bytes> {
    let (sender, mut receiver) = mpsc::channel(PEER_SEND_QUEUE_SIZE);
    tokio::spawn(async move {
        let mut connection = None;
        while let Some(message) = receiver.recv().await {
            if connection.is_none() {
                let Ok(stream) = factory.connect(peer_addr.clone()).await else {
                    continue;
                };
                connection = Some(crate::framing::FramedMessages::new(
                    stream,
                    LengthDelimitedCodec::new(),
                ));
            }

            if connection
                .as_mut()
                .expect("connection initialized")
                .send(message)
                .await
                .is_err()
            {
                connection = None;
            }
        }
    });
    sender
}

/// Read length-delimited gossip frames from `stream` and forward each decoded
/// [`GossipMessage`] to the gossip node via `peer_tx`.
///
/// This function is called once per accepted inbound connection and runs until
/// the stream is closed or `peer_tx` is dropped.
///
/// # Errors
///
/// Returns an `std::io::Error` if the underlying stream produces a framing error.
pub async fn process_inbound_stream<S>(
    stream: S,
    peer_tx: mpsc::Sender<GossipMessage>,
) -> std::io::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let mut framed = crate::framing::FramedMessages::new(stream, LengthDelimitedCodec::new());
    while let Some(result) = framed.receive().await {
        match result {
            Ok(bytes) => {
                if let Ok(msg) = GossipMessage::decode(&bytes)
                    && peer_tx.send(msg).await.is_err()
                {
                    break;
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    use std::{
        future::Future,
        io,
        pin::Pin,
        sync::atomic::{AtomicUsize, Ordering},
    };
    use tokio::{
        io::DuplexStream,
        sync::mpsc,
        time::{Duration, timeout},
    };
    use tokio_util::codec::Framed;

    struct MockListener;

    struct EventCounter(Arc<AtomicUsize>);

    impl tracing::Subscriber for EventCounter {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, _: &tracing::Event<'_>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    impl crate::factory::Listener for MockListener {
        type Stream = DuplexStream;
        type Address = u8;

        fn accept(
            &mut self,
        ) -> Pin<
            Box<dyn Future<Output = io::Result<(Self::Stream, Option<Self::Address>)>> + Send + '_>,
        > {
            Box::pin(async { Err(io::Error::new(io::ErrorKind::Unsupported, "not used")) })
        }
    }

    struct MockFactory {
        connections: mpsc::UnboundedSender<DuplexStream>,
        connect_count: Arc<AtomicUsize>,
    }

    impl Factory for MockFactory {
        type Stream = DuplexStream;
        type Listener = MockListener;
        type Address = u8;

        fn connect(
            &self,
            _addr: Self::Address,
        ) -> Pin<Box<dyn Future<Output = io::Result<Self::Stream>> + Send>> {
            let connections = self.connections.clone();
            let connect_count = self.connect_count.clone();
            Box::pin(async move {
                connect_count.fetch_add(1, Ordering::SeqCst);
                let (outgoing, incoming) = tokio::io::duplex(1024);
                connections
                    .send(incoming)
                    .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "test ended"))?;
                Ok(outgoing)
            })
        }

        fn listen(
            &self,
            _bind_addr: Option<Self::Address>,
        ) -> Pin<Box<dyn Future<Output = io::Result<Self::Listener>> + Send>> {
            Box::pin(async { Err(io::Error::new(io::ErrorKind::Unsupported, "not used")) })
        }

        fn address(&self) -> Option<Self::Address> {
            None
        }
    }

    #[tokio::test]
    async fn rejected_full_peer_does_not_block_other_peers() {
        let events = Arc::new(AtomicUsize::new(0));
        let _subscriber = tracing::subscriber::set_default(EventCounter(events.clone()));
        let (connections, _rx) = mpsc::unbounded_channel();
        let factory = Arc::new(MockFactory {
            connections,
            connect_count: Arc::new(AtomicUsize::new(0)),
        });
        let keypair = Keypair::generate();
        let (_local_tx, local_rx) = mpsc::channel(1);
        let (_peer_tx, peer_rx) = mpsc::channel(1);
        let (upper_tx, _upper_rx) = mpsc::channel(1);
        let mut node = GossipNode {
            network_id: Uuid::nil(),
            overlay_peer_store: PeerStore::new(Some(keypair.address), []),
            keypair: Arc::new(keypair),
            lower_factory: factory,
            peer_store: PeerStore::new(None, [1, 2]),
            cache: SeenCache::with_default(),
            local_rx,
            peer_rx,
            upper_tx,
            default_ttl: 7,
            peer_senders: HashMap::new(),
        };
        let (blocked_tx, _blocked_rx) = mpsc::channel(1);
        blocked_tx
            .try_send(Bytes::from_static(b"occupied"))
            .unwrap();
        let (healthy_tx, mut healthy_rx) = mpsc::channel(1);
        node.peer_senders.insert(1, blocked_tx);
        node.peer_senders.insert(2, healthy_tx);
        let msg = node.create_signed_message(None, b"hello".to_vec());
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        timeout(
            Duration::from_secs(1),
            node.broadcast_with_done(&msg, Some(done_tx)),
        )
        .await
        .unwrap();
        assert!(done_rx.await.is_ok());
        assert_eq!(events.load(Ordering::SeqCst), 1);
        let received = healthy_rx.recv().await.unwrap();
        assert_eq!(GossipMessage::decode(&received).unwrap().payload, b"hello");
    }

    #[tokio::test]
    async fn full_upper_queue_does_not_block_relay() {
        let (connections, _rx) = mpsc::unbounded_channel();
        let factory = Arc::new(MockFactory {
            connections,
            connect_count: Arc::new(AtomicUsize::new(0)),
        });
        let keypair = Keypair::generate();
        let (_local_tx, local_rx) = mpsc::channel(1);
        let (_peer_tx, peer_rx) = mpsc::channel(1);
        let (upper_tx, _upper_rx) = mpsc::channel(1);
        let mut node = GossipNode {
            network_id: Uuid::nil(),
            overlay_peer_store: PeerStore::new(Some(keypair.address), []),
            keypair: Arc::new(keypair),
            lower_factory: factory,
            peer_store: PeerStore::new(None, [1]),
            cache: SeenCache::with_default(),
            local_rx,
            peer_rx,
            upper_tx,
            default_ttl: 7,
            peer_senders: HashMap::new(),
        };
        let (peer_tx, mut peer_rx) = mpsc::channel(2);
        node.peer_senders.insert(1, peer_tx);
        let first = node.create_signed_message(None, b"first".to_vec());
        let second = node.create_signed_message(None, b"second".to_vec());
        timeout(Duration::from_secs(1), async {
            node.handle_peer(first).await;
            node.handle_peer(second).await;
        })
        .await
        .unwrap();
        assert_eq!(
            GossipMessage::decode(&peer_rx.recv().await.unwrap())
                .unwrap()
                .payload,
            b"first"
        );
        assert_eq!(
            GossipMessage::decode(&peer_rx.recv().await.unwrap())
                .unwrap()
                .payload,
            b"second"
        );
    }

    #[tokio::test]
    async fn reconnects_on_a_later_message_after_a_write_failure() {
        let (connections_tx, mut connections_rx) = mpsc::unbounded_channel();
        let connect_count = Arc::new(AtomicUsize::new(0));
        let factory = Arc::new(MockFactory {
            connections: connections_tx,
            connect_count: connect_count.clone(),
        });
        let sender = spawn_peer_sender(factory, 1);

        sender.send(Bytes::from_static(b"first")).await.unwrap();
        let first = timeout(Duration::from_secs(2), connections_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let mut first_framed = Framed::new(first, LengthDelimitedCodec::new());
        assert_eq!(
            first_framed.next().await.unwrap().unwrap().as_ref(),
            b"first"
        );
        drop(first_framed);

        sender.send(Bytes::from_static(b"dropped")).await.unwrap();
        sender
            .send(Bytes::from_static(b"after reconnect"))
            .await
            .unwrap();
        let second = timeout(Duration::from_secs(2), connections_rx.recv())
            .await
            .expect("a later message should establish a replacement connection")
            .unwrap();
        let mut second_framed = Framed::new(second, LengthDelimitedCodec::new());
        assert_eq!(
            timeout(Duration::from_secs(2), second_framed.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .as_ref(),
            b"after reconnect"
        );
        assert_eq!(connect_count.load(Ordering::SeqCst), 2);
    }
}
