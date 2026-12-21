//! Rewrites the remote address of inbound streams.

use std::{
    future::Future,
    hash::Hash,
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use serde::{Serialize, de::DeserializeOwned};
use std::fmt::Debug;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};

use crate::factory::{Factory, Listener};

/// Maps addresses between a lower and an upper address space.
pub trait AddressMap<L, U>: Send + Sync + 'static {
    /// Converts an inbound stream's address. `head` holds the bytes peeked
    /// from the start of the stream (up to the configured peek length).
    /// Returning `None` drops the stream.
    fn inbound(&self, lower: Option<&L>, head: &[u8]) -> Option<U>;
    /// Converts an upper address for `connect`.
    fn outbound(&self, upper: &U) -> io::Result<L>;
    /// This node's upper address given its lower address.
    fn local(&self, _lower: Option<L>) -> Option<U> {
        None
    }
}

/// Wrapper that replays peeked bytes before reading the inner stream.
pub struct Peeked<S> {
    head: Vec<u8>,
    pos: usize,
    inner: S,
}

impl<S: AsyncRead + Unpin> AsyncRead for Peeked<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pos < self.head.len() {
            let n = (self.head.len() - self.pos).min(buf.remaining());
            let pos = self.pos;
            buf.put_slice(&self.head[pos..pos + n]);
            self.pos += n;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Peeked<S> {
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
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Converts inbound addresses (optionally from a stream header) and outbound
/// addresses with a caller-supplied [`AddressMap`].
pub struct AddressConverter<F: Factory, U, M> {
    lower: Arc<F>,
    map: Arc<M>,
    peek: usize,
    _upper: std::marker::PhantomData<fn() -> U>,
}

impl<F: Factory, U, M> AddressConverter<F, U, M> {
    /// `peek` is the number of header bytes read before conversion; `0`
    /// converts from the lower address alone. Peeking returns early at EOF.
    pub fn new(lower: Arc<F>, map: M, peek: usize) -> Self {
        Self {
            lower,
            map: Arc::new(map),
            peek,
            _upper: std::marker::PhantomData,
        }
    }
}

/// Listener returned by [`AddressConverter`].
pub struct ConvertedListener<F: Factory, U, M> {
    lower: F::Listener,
    map: Arc<M>,
    peek: usize,
    _upper: std::marker::PhantomData<fn() -> U>,
}

impl<F, U, M> Listener for ConvertedListener<F, U, M>
where
    F: Factory,
    U: Send + 'static,
    M: AddressMap<F::Address, U>,
{
    type Stream = Peeked<F::Stream>;
    type Address = U;

    fn accept(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = io::Result<(Self::Stream, Option<U>)>> + Send + '_>> {
        Box::pin(async move {
            loop {
                let (mut stream, lower) = self.lower.accept().await?;
                let mut head = vec![0; self.peek];
                let mut filled = 0;
                while filled < head.len() {
                    match stream.read(&mut head[filled..]).await {
                        Ok(0) => break,
                        Ok(n) => filled += n,
                        Err(error) => {
                            tracing::warn!(%error, "address converter: peek failed");
                            filled = 0;
                            break;
                        }
                    }
                }
                head.truncate(filled);
                match self.map.inbound(lower.as_ref(), &head) {
                    Some(upper) => {
                        return Ok((
                            Peeked {
                                head,
                                pos: 0,
                                inner: stream,
                            },
                            Some(upper),
                        ));
                    }
                    None => continue,
                }
            }
        })
    }
}

impl<F, U, M> Factory for AddressConverter<F, U, M>
where
    F: Factory,
    U: Clone + Send + Sync + Unpin + Serialize + DeserializeOwned + Eq + Hash + Debug + 'static,
    M: AddressMap<F::Address, U>,
{
    type Stream = Peeked<F::Stream>;
    type Listener = ConvertedListener<F, U, M>;
    type Address = U;

    fn connect(&self, addr: U) -> Pin<Box<dyn Future<Output = io::Result<Self::Stream>> + Send>> {
        let lower = self.map.outbound(&addr).map(|a| self.lower.connect(a));
        Box::pin(async move {
            let stream = lower?.await?;
            Ok(Peeked {
                head: Vec::new(),
                pos: 0,
                inner: stream,
            })
        })
    }

    fn listen(
        &self,
        bind: Option<U>,
    ) -> Pin<Box<dyn Future<Output = io::Result<Self::Listener>> + Send>> {
        let lower_bind = match bind.as_ref().map(|a| self.map.outbound(a)).transpose() {
            Ok(bind) => bind,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        let lower = self.lower.clone();
        let map = self.map.clone();
        let peek = self.peek;
        Box::pin(async move {
            Ok(ConvertedListener {
                lower: lower.listen(lower_bind).await?,
                map,
                peek,
                _upper: std::marker::PhantomData,
            })
        })
    }

    fn address(&self) -> Option<U> {
        self.map.local(self.lower.address())
    }
}
