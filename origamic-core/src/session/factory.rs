//! A protocol-independent factory for keyed, message-backed byte streams.
//!
//! Protocol adapters classify incoming messages into [`SessionEvent`]s and
//! provide key allocation and encoding through [`SessionPolicy`]. The actor
//! owns the registry and serializes connect, receive, and lifecycle changes.

use std::{
    collections::HashMap,
    fmt::Debug,
    future::Future,
    hash::Hash,
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};

use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::{Mutex, Notify, mpsc, oneshot},
};

use crate::{
    factory::{Factory, Listener},
    route::keyed::DeliveryError,
    session::{
        message::MessageEncoder,
        registry::{KeyedSessionFactory, SessionStream},
    },
};

/// A classified inbound event. Authentication and recipient filtering belong
/// to the caller's protocol adapter, not this factory.
pub enum SessionEvent<K, A> {
    /// Data for an existing key or, if `open` is true, a new incoming stream.
    Data {
        key: K,
        peer: A,
        data: Vec<u8>,
        open: bool,
    },
    /// A remote close, including one for an unknown key.
    Close(K),
}

/// Protocol-specific key allocation and message encoding.
pub trait SessionPolicy: Send + Sync + Unpin + 'static {
    /// Address exposed through `Factory`.
    type Address: Clone
        + Send
        + Sync
        + Unpin
        + Serialize
        + DeserializeOwned
        + Eq
        + Hash
        + Debug
        + 'static;
    /// Opaque key identifying one session, including its remote peer.
    type Key: Clone + Eq + Hash + Send + Sync + Unpin + 'static;
    /// Encoder for outbound data and close events.
    type Encoder: MessageEncoder + 'static;

    /// Allocates a candidate key. Collisions are rejected, not replaced.
    fn new_key(&mut self, peer: &Self::Address) -> io::Result<Self::Key>;
    /// Constructs the encoder corresponding to a session key.
    fn encoder(&self, key: &Self::Key) -> Self::Encoder;
}

/// Resource limits for a session factory.
pub struct SessionLimits {
    /// Receive chunks buffered per session.
    pub receive: usize,
    /// Outstanding outbound confirmations per stream.
    pub pending_writes: usize,
    /// Maximum number of recently closed keys.
    pub retired: usize,
    /// Number of accepted streams awaiting `accept`.
    pub accepted: usize,
    /// Number of queued local connect requests.
    pub connects: usize,
}

enum Command<K> {
    Remove(K, u64),
    Close(K, u64),
}

struct Failures {
    count: AtomicUsize,
    notify: Notify,
}

impl Failures {
    fn report(&self) {
        let _ = self
            .count
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                Some(n.saturating_add(1))
            });
        self.notify.notify_one();
    }

    fn take(&self) -> bool {
        self.count
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .is_ok()
    }
}

/// Stream returned by a [`SessionFactory`].
pub struct ManagedSession<P: SessionPolicy> {
    inner: SessionStream<P::Encoder>,
    key: P::Key,
    generation: u64,
    commands: mpsc::UnboundedSender<Command<P::Key>>,
    removed: bool,
    _lifetime: Arc<dyn Send + Sync>,
}

impl<P: SessionPolicy> AsyncRead for ManagedSession<P> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<P: SessionPolicy> AsyncWrite for ManagedSession<P> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, data)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_shutdown(cx);
        if result.is_ready() && !self.removed && self.inner.close_queued() {
            let _ = self
                .commands
                .send(Command::Remove(self.key.clone(), self.generation));
            self.removed = true;
        }
        result
    }
}

impl<P: SessionPolicy> Drop for ManagedSession<P> {
    fn drop(&mut self) {
        if !self.removed {
            let command = if self.inner.close_queued() {
                Command::Remove(self.key.clone(), self.generation)
            } else {
                Command::Close(self.key.clone(), self.generation)
            };
            let _ = self.commands.send(command);
        }
    }
}

type Accepted<P> = (ManagedSession<P>, <P as SessionPolicy>::Address);
type Connect<P> = (
    <P as SessionPolicy>::Address,
    oneshot::Sender<io::Result<ManagedSession<P>>>,
);

/// Protocol-neutral factory backed by classified input and encoded output.
pub struct SessionFactory<P: SessionPolicy> {
    local: Option<P::Address>,
    connects: mpsc::Sender<Connect<P>>,
    incoming: Arc<Mutex<mpsc::Receiver<Accepted<P>>>>,
    failures: Arc<Failures>,
    commands: mpsc::UnboundedSender<Command<P::Key>>,
    lifetime: Arc<dyn Send + Sync>,
}

impl<P: SessionPolicy> Clone for SessionFactory<P> {
    fn clone(&self) -> Self {
        Self {
            local: self.local.clone(),
            connects: self.connects.clone(),
            incoming: self.incoming.clone(),
            failures: self.failures.clone(),
            commands: self.commands.clone(),
            lifetime: self.lifetime.clone(),
        }
    }
}

impl<P: SessionPolicy> SessionFactory<P> {
    /// Creates a listener sharing this factory's accepted-session queue.
    pub fn listener(&self) -> SessionListener<P> {
        SessionListener {
            incoming: self.incoming.clone(),
            failures: self.failures.clone(),
            _commands: self.commands.clone(),
            _lifetime: self.lifetime.clone(),
        }
    }

    /// Starts a factory. `lifetime` keeps the supplied message service alive
    /// for as long as a factory, listener or session exists.
    pub fn start(
        policy: P,
        local: Option<P::Address>,
        incoming: mpsc::Receiver<SessionEvent<P::Key, P::Address>>,
        outgoing: mpsc::Sender<<P::Encoder as MessageEncoder>::Message>,
        lifetime: Arc<dyn Send + Sync>,
        limits: SessionLimits,
    ) -> io::Result<Self> {
        if limits.accepted == 0 || limits.connects == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "session queue limits must be nonzero",
            ));
        }
        let sessions = KeyedSessionFactory::new(
            outgoing.clone(),
            limits.receive,
            limits.pending_writes,
            limits.retired,
        )?;
        let (commands, command_rx) = mpsc::unbounded_channel();
        let (connects, connect_rx) = mpsc::channel(limits.connects);
        let (accepted, receiver) = mpsc::channel(limits.accepted);
        let failures = Arc::new(Failures {
            count: AtomicUsize::new(0),
            notify: Notify::new(),
        });
        let actor = Actor {
            policy,
            sessions,
            incoming,
            outgoing,
            accepted,
            connect_rx,
            command_rx,
            commands: commands.downgrade(),
            failures: failures.clone(),
            lifetime: Arc::downgrade(&lifetime),
            generations: HashMap::new(),
            next_generation: 0,
        };
        tokio::spawn(actor.run());
        Ok(Self {
            local,
            connects,
            incoming: Arc::new(Mutex::new(receiver)),
            failures,
            commands,
            lifetime,
        })
    }
}

/// Listener for incoming keyed sessions.
pub struct SessionListener<P: SessionPolicy> {
    incoming: Arc<Mutex<mpsc::Receiver<Accepted<P>>>>,
    failures: Arc<Failures>,
    _commands: mpsc::UnboundedSender<Command<P::Key>>,
    _lifetime: Arc<dyn Send + Sync>,
}

impl<P: SessionPolicy> Listener for SessionListener<P> {
    type Stream = ManagedSession<P>;
    type Address = P::Address;
    fn accept(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = io::Result<(Self::Stream, Option<Self::Address>)>> + Send + '_>>
    {
        Box::pin(async move {
            loop {
                if self.failures.take() {
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "session accept queue full",
                    ));
                }
                tokio::select! {
                    _ = self.failures.notify.notified() => {}
                    result = async { self.incoming.lock().await.recv().await } => {
                        return result.map(|(stream, peer)| (stream, Some(peer)))
                            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "session factory stopped"));
                    }
                }
            }
        })
    }
}

impl<P: SessionPolicy> Factory for SessionFactory<P> {
    type Address = P::Address;
    type Stream = ManagedSession<P>;
    type Listener = SessionListener<P>;

    fn connect(
        &self,
        peer: Self::Address,
    ) -> Pin<Box<dyn Future<Output = io::Result<Self::Stream>> + Send>> {
        let connects = self.connects.clone();
        Box::pin(async move {
            let (response, receive) = oneshot::channel();
            connects.send((peer, response)).await.map_err(|_| {
                io::Error::new(io::ErrorKind::BrokenPipe, "session factory stopped")
            })?;
            receive
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "session factory stopped"))?
        })
    }

    fn listen(
        &self,
        bind: Option<Self::Address>,
    ) -> Pin<Box<dyn Future<Output = io::Result<Self::Listener>> + Send>> {
        let valid = bind.is_none() || bind == self.local;
        let listener = self.listener();
        Box::pin(async move {
            if !valid {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "session factory cannot bind this address",
                ));
            }
            Ok(listener)
        })
    }
    fn address(&self) -> Option<Self::Address> {
        self.local.clone()
    }
}

struct Actor<P: SessionPolicy> {
    policy: P,
    sessions: KeyedSessionFactory<P::Key, P::Encoder>,
    incoming: mpsc::Receiver<SessionEvent<P::Key, P::Address>>,
    outgoing: mpsc::Sender<<P::Encoder as MessageEncoder>::Message>,
    accepted: mpsc::Sender<Accepted<P>>,
    connect_rx: mpsc::Receiver<Connect<P>>,
    command_rx: mpsc::UnboundedReceiver<Command<P::Key>>,
    commands: mpsc::WeakUnboundedSender<Command<P::Key>>,
    failures: Arc<Failures>,
    lifetime: std::sync::Weak<dyn Send + Sync>,
    generations: HashMap<P::Key, u64>,
    next_generation: u64,
}

impl<P: SessionPolicy> Actor<P> {
    async fn run(mut self) {
        let mut connects_open = true;
        loop {
            tokio::select! {
                command = self.command_rx.recv() => match command {
                    Some(Command::Remove(key, generation)) => {
                        if self.generations.get(&key) == Some(&generation) {
                            self.remove(key);
                        }
                    }
                    Some(Command::Close(key, generation)) => {
                        if self.generations.get(&key) == Some(&generation) {
                            self.remove(key.clone());
                            self.send_close(&key);
                        }
                    }
                    None => break,
                },
                connect = self.connect_rx.recv(), if connects_open => match connect {
                    Some((peer, response)) => {
                        let result = self.policy.new_key(&peer).and_then(|key| self.stream(key));
                        let _ = response.send(result);
                    }
                    None => connects_open = false,
                },
                event = self.incoming.recv() => match event {
                    Some(event) => self.event(event),
                    None => break,
                },
            }
        }
        self.sessions
            .table_mut()
            .fail_all(io::ErrorKind::BrokenPipe, "session input stopped");
    }

    fn stream(&mut self, key: P::Key) -> io::Result<ManagedSession<P>> {
        let lifetime = self
            .lifetime
            .upgrade()
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "session service stopped"))?;
        let commands = self
            .commands
            .upgrade()
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "session factory stopped"))?;
        let generation = self.next_generation;
        let next_generation = generation
            .checked_add(1)
            .ok_or_else(|| io::Error::other("session generation exhausted"))?;
        let stream = self
            .sessions
            .create(key.clone(), self.policy.encoder(&key))?
            .into_stream();
        self.next_generation = next_generation;
        self.generations.insert(key.clone(), generation);
        Ok(ManagedSession {
            inner: stream,
            key,
            generation,
            commands,
            removed: false,
            _lifetime: lifetime,
        })
    }

    fn event(&mut self, event: SessionEvent<P::Key, P::Address>) {
        let (key, peer, data, open) = match event {
            SessionEvent::Close(key) => {
                self.remove(key);
                return;
            }
            SessionEvent::Data {
                key,
                peer,
                data,
                open,
            } => (key, peer, data, open),
        };
        if self.sessions.table().is_retired(&key) {
            return;
        }
        if self.sessions.table().contains(&key) {
            match self.sessions.table_mut().deliver(&key, data) {
                Ok(()) => {}
                Err(DeliveryError::Full(_)) => {
                    self.generations.remove(&key);
                    self.sessions.table_mut().fail(
                        key.clone(),
                        io::Error::new(io::ErrorKind::OutOfMemory, "session receive queue full"),
                    );
                    self.send_close(&key);
                }
                Err(DeliveryError::Closed(_)) | Err(DeliveryError::Unknown(_)) => self.remove(key),
            }
            return;
        }
        if !open {
            return;
        }
        let stream = match self.stream(key.clone()) {
            Ok(stream) => stream,
            Err(error) => {
                tracing::warn!(%error, "session creation failed");
                return;
            }
        };
        if !data.is_empty()
            && let Err(error) = self.sessions.table_mut().deliver(&key, data)
        {
            tracing::warn!(?error, "initial session delivery failed");
            self.remove(key);
            return;
        }
        if let Err(error) = self.accepted.try_send((stream, peer)) {
            tracing::warn!(%error, "session accept queue rejected stream");
            self.remove(key.clone());
            self.send_close(&key);
            self.failures.report();
        }
    }

    fn remove(&mut self, key: P::Key) {
        self.generations.remove(&key);
        self.sessions.table_mut().close(key);
    }

    fn send_close(&self, key: &P::Key) {
        let (done, _completion) = oneshot::channel();
        match self.policy.encoder(key).close(done) {
            Ok(message) => {
                if let Err(error) = self.outgoing.try_send(message) {
                    tracing::warn!(%error, "session close dispatch failed");
                }
            }
            Err(error) => tracing::warn!(%error, "session close encoding failed"),
        }
    }
}

#[cfg(test)]
mod tests;
