//! Overlay facade composed from a gossip service and a keyed session factory.

use std::{any::Any, fmt, future::Future, io, pin::Pin, sync::Arc};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{broadcast, mpsc, oneshot},
};
use uuid::Uuid;

use crate::{
    discovery::PeerDiscovery,
    error::SendError,
    factory::{Factory, Listener},
    gossip::{node::OutgoingLocalMessage, peers::PeerStore, service::GossipService},
    layer::address::AddressConverter,
    overlay::{
        address::{Keypair, OverlayAddress},
        frame_address::{FrameAddress, PEEK},
        gossip_factory::GossipMessageFactory,
        session_codec::{self as codec, TaggedOverlayEncoder},
    },
    session::factory::{
        ManagedSession, SessionEvent, SessionFactory, SessionLimits, SessionListener, SessionPolicy,
    },
};

/// Overlay policy for mapping peer identities and stream IDs to session keys.
pub struct OverlaySessionPolicy;

impl SessionPolicy for OverlaySessionPolicy {
    type Address = OverlayAddress;
    type Key = (OverlayAddress, u64);
    type Encoder = TaggedOverlayEncoder;

    fn new_key(&mut self, peer: &OverlayAddress) -> io::Result<Self::Key> {
        Ok((*peer, rand::random()))
    }

    fn encoder(&self, key: &Self::Key) -> Self::Encoder {
        TaggedOverlayEncoder::new(*key)
    }
}

/// Stream returned by the composed overlay.
pub type OverlaySession = ManagedSession<OverlaySessionPolicy>;

/// Public overlay handle. Only the lower address type is erased, in `add_peer`.
#[derive(Clone)]
pub struct OverlayContext {
    network_id: Uuid,
    address: OverlayAddress,
    sessions: SessionFactory<OverlaySessionPolicy>,
    outgoing: mpsc::Sender<OutgoingLocalMessage>,
    overlay_peers: PeerStore<OverlayAddress>,
    add_lower_peer: Arc<dyn Fn(Box<dyn Any + Send>) -> bool + Send + Sync>,
}

impl fmt::Debug for OverlayContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OverlayContext")
            .field("network_id", &self.network_id)
            .field("address", &self.address)
            .finish()
    }
}

impl OverlayContext {
    /// Starts an overlay above the supplied transport.
    pub async fn try_new<F: Factory>(
        network_id: Uuid,
        keypair: Keypair,
        lower: Arc<F>,
        peers: Vec<F::Address>,
    ) -> io::Result<Self> {
        Self::try_new_with_discovery(network_id, keypair, lower, peers, None).await
    }

    /// Starts an overlay with an independent lower-layer discovery source.
    pub async fn try_new_with_discovery<F: Factory>(
        network_id: Uuid,
        keypair: Keypair,
        lower: Arc<F>,
        peers: Vec<F::Address>,
        discovery: Option<Arc<dyn PeerDiscovery<Address = F::Address>>>,
    ) -> io::Result<Self> {
        let address = keypair.address;
        let mut service =
            GossipService::start(network_id, keypair, lower, peers, discovery).await?;
        let incoming = service
            .take_incoming()
            .expect("new gossip service has an incoming receiver");
        let service = Arc::new(service);
        let gossip_messages = Arc::new(GossipMessageFactory::new(
            address,
            incoming,
            service.outgoing.clone(),
        ));
        let messages = AddressConverter::new(gossip_messages.clone(), FrameAddress, PEEK);
        // Write path: session encoder -> ordered pump -> message factory -> gossip node.
        let (writes, mut pending) = mpsc::channel::<OutgoingLocalMessage>(256);
        let direct = service.outgoing.clone();
        tokio::spawn(async move {
            while let Some(mut message) = pending.recv().await {
                let Some(recipient) = message.recipient else {
                    if direct.send(message).await.is_err() {
                        break;
                    }
                    continue;
                };
                let done = message.done_tx.take();
                let sent = async {
                    let mut stream = gossip_messages.connect(recipient).await?;
                    stream.write_all(&message.payload).await?;
                    stream.shutdown().await
                }
                .await;
                match (sent, done) {
                    (Ok(()), Some(done)) => {
                        let _ = done.send(());
                    }
                    (Err(error), _) => tracing::warn!(%error, "overlay write failed"),
                    _ => {}
                }
            }
        });
        let mut frames = messages.listen(None).await?;
        let (events, receiver) = mpsc::channel(256);
        let sessions = SessionFactory::start(
            OverlaySessionPolicy,
            Some(address),
            receiver,
            writes,
            service.clone(),
            SessionLimits {
                receive: 256,
                pending_writes: 256,
                retired: 4096,
                accepted: 128,
                connects: 128,
            },
        )?;
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = events.closed() => break,
                    accepted = frames.accept() => {
                        let (mut stream, key) = match accepted {
                            Ok((stream, Some(key))) => (stream, key),
                            Ok(_) => continue,
                            Err(_) => break,
                        };
                        let mut bytes = Vec::new();
                        if stream.read_to_end(&mut bytes).await.is_err() { continue; }
                        let Some(frame) = codec::decode_stream_payload(&bytes) else { continue; };
                        let event = if frame.is_close {
                            SessionEvent::Close(key)
                        } else {
                            SessionEvent::Data { key, peer: key.0, open: frame.is_init || !frame.data.is_empty(), data: frame.data }
                        };
                        if events.send(event).await.is_err() { break; }
                    }
                }
            }
        });
        let overlay_peers = service.overlay_peers.clone();
        let outgoing = service.outgoing.clone();
        let add_lower_peer = Arc::new(move |peer: Box<dyn Any + Send>| {
            peer.downcast::<F::Address>()
                .is_ok_and(|peer| service.lower_peers.add_peer(*peer))
        });
        Ok(Self {
            network_id,
            address,
            sessions,
            outgoing,
            overlay_peers,
            add_lower_peer,
        })
    }

    /// Adds a lower-transport peer, returning false for an incompatible address.
    pub fn add_peer<A: Send + 'static>(&self, address: A) -> bool {
        (self.add_lower_peer)(Box::new(address))
    }
    /// Returns the network identifier.
    pub fn network_id(&self) -> Uuid {
        self.network_id
    }
    /// Returns the local overlay address.
    pub fn address(&self) -> OverlayAddress {
        self.address
    }
    /// Creates a listener sharing the accepted session queue.
    pub fn listen(&self) -> OverlayListener {
        OverlayListener {
            inner: self.sessions.listener(),
            local: self.address,
        }
    }
    /// Broadcasts an application payload; completion confirms local fanout only.
    pub async fn broadcast(&self, payload: Vec<u8>) -> Result<(), SendError> {
        self.send(OutgoingLocalMessage::broadcast(Self::tag(payload)?))
            .await
    }
    /// Sends an application payload to one overlay identity.
    pub async fn send_to(
        &self,
        recipient: OverlayAddress,
        payload: Vec<u8>,
    ) -> Result<(), SendError> {
        self.send(OutgoingLocalMessage::to(recipient, Self::tag(payload)?))
            .await
    }

    fn tag(payload: Vec<u8>) -> Result<Vec<u8>, SendError> {
        codec::application_payload(payload).map_err(|_| SendError::EncodingFailed)
    }

    async fn send(&self, mut message: OutgoingLocalMessage) -> Result<(), SendError> {
        let (done, completion) = oneshot::channel();
        message.done_tx = Some(done);
        self.outgoing.send(message).await?;
        completion.await.map_err(|_| SendError::FanoutFailed)
    }
}

/// Listener for incoming composed-overlay sessions.
pub struct OverlayListener {
    inner: SessionListener<OverlaySessionPolicy>,
    local: OverlayAddress,
}

impl OverlayListener {
    /// Accepts a session and its authenticated remote address.
    pub async fn accept(&mut self) -> io::Result<(OverlaySession, OverlayAddress)> {
        let (stream, peer) = self.inner.accept().await?;
        let peer = peer.ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "session has no peer address")
        })?;
        Ok((stream, peer))
    }
    /// Returns this listener's local overlay address.
    pub fn local_addr(&self) -> io::Result<OverlayAddress> {
        Ok(self.local)
    }
}

impl Listener for OverlayListener {
    type Stream = OverlaySession;
    type Address = OverlayAddress;
    fn accept(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = io::Result<(Self::Stream, Option<Self::Address>)>> + Send + '_>>
    {
        Box::pin(async move {
            OverlayListener::accept(self)
                .await
                .map(|(stream, peer)| (stream, Some(peer)))
        })
    }
}

impl PeerDiscovery for OverlayContext {
    type Address = OverlayAddress;
    fn known_peers(&self) -> Vec<Self::Address> {
        self.overlay_peers.get_peers()
    }
    fn subscribe_peers(&self) -> broadcast::Receiver<Self::Address> {
        self.overlay_peers.subscribe()
    }
}

impl Factory for OverlayContext {
    type Stream = OverlaySession;
    type Listener = OverlayListener;
    type Address = OverlayAddress;
    fn connect(
        &self,
        peer: Self::Address,
    ) -> Pin<Box<dyn Future<Output = io::Result<Self::Stream>> + Send>> {
        self.sessions.connect(peer)
    }
    fn listen(
        &self,
        bind: Option<Self::Address>,
    ) -> Pin<Box<dyn Future<Output = io::Result<Self::Listener>> + Send>> {
        let valid = bind.is_none() || bind == Some(self.address);
        let listener = self.listen();
        Box::pin(async move {
            if !valid {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "overlay cannot bind another address",
                ));
            }
            Ok(listener)
        })
    }
    fn address(&self) -> Option<Self::Address> {
        Some(self.address)
    }
}
