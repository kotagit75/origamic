//! Single-owner registry for bounded, keyed byte-stream sessions.

#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet, VecDeque},
    hash::Hash,
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

use futures_util::task::AtomicWaker;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{mpsc, oneshot};

use crate::{
    route::keyed::{DeliveryError, KeyedRouter},
    session::{
        channel::ChannelReader,
        message::{MessageEncoder, MessageWriter},
    },
};

/// Shared terminal failure for a session's write side.
#[derive(Default)]
pub struct WriteFailure {
    failed: AtomicBool,
    waker: AtomicWaker,
}

impl WriteFailure {
    /// Marks the write side failed and wakes a pending writer.
    pub fn fail(&self) {
        self.failed.store(true, Ordering::Release);
        self.waker.wake();
    }

    /// Registers the caller's waker and returns an error after failure.
    pub fn check(&self, cx: &Context<'_>) -> io::Result<()> {
        self.waker.register(cx.waker());
        if self.failed.load(Ordering::Acquire) {
            Err(io::Error::new(io::ErrorKind::BrokenPipe, "session failed"))
        } else {
            Ok(())
        }
    }
}

struct Failure {
    read: oneshot::Sender<io::Error>,
    write: Arc<WriteFailure>,
}

/// Routes bytes by an opaque key; its single owner controls lifecycle.
///
/// Closed keys are retained in a bounded FIFO tombstone cache. After eviction,
/// a delayed message may be mistaken for a new session unless the protocol
/// supplies an additional generation or freshness guarantee.
pub struct SessionTable<K> {
    routes: KeyedRouter<K, Vec<u8>>,
    failures: HashMap<K, Failure>,
    retired: HashSet<K>,
    order: VecDeque<K>,
    max_retired: usize,
}

/// Read and write components produced for one registered session.
pub struct SessionParts<C: MessageEncoder> {
    /// Ordered byte input for the session.
    pub reader: ChannelReader,
    /// Encoded message output for the session.
    pub writer: MessageWriter<C>,
    /// Failure notification for pending and subsequent writes.
    pub write_failure: Arc<WriteFailure>,
}

impl<C: MessageEncoder> SessionParts<C> {
    /// Combines the session halves into a bidirectional stream.
    pub fn into_stream(self) -> SessionStream<C> {
        SessionStream {
            reader: self.reader,
            writer: self.writer,
            write_failure: self.write_failure,
        }
    }
}

/// Bidirectional stream composed from a registered session's two halves.
///
/// The owner of the registry remains responsible for removing the key when the
/// stream closes or is dropped.
pub struct SessionStream<C: MessageEncoder> {
    reader: ChannelReader,
    writer: MessageWriter<C>,
    write_failure: Arc<WriteFailure>,
}

impl<C: MessageEncoder> SessionStream<C> {
    /// Whether a shutdown message has entered the outbound queue.
    pub fn close_queued(&self) -> bool {
        self.writer.close_queued()
    }
}

impl<C: MessageEncoder> AsyncRead for SessionStream<C> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.reader).poll_read(cx, buf)
    }
}

impl<C: MessageEncoder> AsyncWrite for SessionStream<C> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.write_failure.check(cx)?;
        Pin::new(&mut self.writer).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.write_failure.check(cx)?;
        Pin::new(&mut self.writer).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.writer.is_closed() {
            return Poll::Ready(Ok(()));
        }
        self.write_failure.check(cx)?;
        Pin::new(&mut self.writer).poll_shutdown(cx)
    }
}

/// Constructs keyed sessions from protocol-independent input and output halves.
///
/// The caller owns classification, key allocation, accept/connect policy, and
/// lifecycle events; this type does not bind or poll a lower transport.
pub struct KeyedSessionFactory<K, C: MessageEncoder> {
    table: SessionTable<K>,
    sender: mpsc::Sender<C::Message>,
    receive_capacity: usize,
    max_pending: usize,
}

impl<K: Eq + Hash + Clone, C: MessageEncoder> KeyedSessionFactory<K, C> {
    /// Configures the bounded receive and write queues and closed-key cache.
    pub fn new(
        sender: mpsc::Sender<C::Message>,
        receive_capacity: usize,
        max_pending: usize,
        max_retired: usize,
    ) -> io::Result<Self> {
        if receive_capacity == 0 || max_pending == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "session limits must be nonzero",
            ));
        }
        Ok(Self {
            table: SessionTable::new(max_retired),
            sender,
            receive_capacity,
            max_pending,
        })
    }

    /// Registers `key` and creates its read and write halves.
    pub fn create(&mut self, key: K, encoder: C) -> io::Result<SessionParts<C>> {
        let writer = MessageWriter::new(encoder, self.sender.clone(), self.max_pending)?;
        let (reader, write_failure) = self.table.register(key, self.receive_capacity)?;
        Ok(SessionParts {
            reader,
            writer,
            write_failure,
        })
    }

    /// Provides access to the single-owner session registry.
    pub fn table(&self) -> &SessionTable<K> {
        &self.table
    }

    /// Provides mutable access for delivery and lifecycle events.
    pub fn table_mut(&mut self) -> &mut SessionTable<K> {
        &mut self.table
    }
}

impl<K> Drop for SessionTable<K> {
    fn drop(&mut self) {
        for (_, failure) in self.failures.drain() {
            failure.write.fail();
            let _ = failure.read.send(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "session table dropped",
            ));
        }
    }
}

impl<K: Eq + Hash + Clone> SessionTable<K> {
    /// Creates a registry with a bounded number of closed-key tombstones.
    pub fn new(max_retired: usize) -> Self {
        Self {
            routes: KeyedRouter::default(),
            failures: HashMap::new(),
            retired: HashSet::new(),
            order: VecDeque::new(),
            max_retired,
        }
    }

    /// Whether a session is active.
    pub fn contains(&self, key: &K) -> bool {
        self.routes.contains(key)
    }

    /// Whether a recently closed key is retained.
    pub fn is_retired(&self, key: &K) -> bool {
        self.retired.contains(key)
    }

    /// Registers a new session; active or retired keys are rejected.
    pub fn register(
        &mut self,
        key: K,
        capacity: usize,
    ) -> io::Result<(ChannelReader, Arc<WriteFailure>)> {
        if capacity == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "session capacity must be nonzero",
            ));
        }
        if self.retired.contains(&key) || self.routes.contains(&key) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "session key already used",
            ));
        }
        let (sender, receiver) = mpsc::channel(capacity);
        self.routes.register(key.clone(), sender).map_err(|_| {
            io::Error::new(io::ErrorKind::AlreadyExists, "session key already used")
        })?;
        let (read, failure) = oneshot::channel();
        let write = Arc::new(WriteFailure::default());
        self.failures.insert(
            key,
            Failure {
                read,
                write: write.clone(),
            },
        );
        Ok((ChannelReader::new(receiver, failure), write))
    }

    /// Delivers without waiting; returns the undelivered data on failure.
    pub fn deliver(&mut self, key: &K, data: Vec<u8>) -> Result<(), DeliveryError<Vec<u8>>> {
        self.routes.try_deliver(key, data)
    }

    /// Closes a session normally and retains the key even when it was unknown.
    pub fn close(&mut self, key: K) {
        self.routes.remove(&key);
        if let Some(failure) = self.failures.remove(&key) {
            failure.write.fail();
        }
        self.retire(key);
    }

    /// Closes a session with an error after its buffered input is read.
    pub fn fail(&mut self, key: K, error: io::Error) {
        self.routes.remove(&key);
        if let Some(failure) = self.failures.remove(&key) {
            failure.write.fail();
            let _ = failure.read.send(error);
        }
        self.retire(key);
    }

    /// Fails all currently active sessions, e.g. after the transport stops.
    pub fn fail_all(&mut self, kind: io::ErrorKind, message: &str) {
        let keys: Vec<_> = self.failures.keys().cloned().collect();
        for key in keys {
            self.fail(key, io::Error::new(kind, message));
        }
    }

    fn retire(&mut self, key: K) {
        if self.max_retired > 0 && self.retired.insert(key.clone()) {
            self.order.push_back(key);
            if self.order.len() > self.max_retired
                && let Some(oldest) = self.order.pop_front()
            {
                self.retired.remove(&oldest);
            }
        }
    }
}
