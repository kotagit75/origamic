use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

use origamic_core::ordering::r#trait::Ordering;

/// Adapter around a Tokio TCP stream for use as an origamic transport stream.
///
/// It forwards asynchronous reads and writes to the underlying stream and
/// implements [`Ordering`] so it can be used with ordering-aware layers.
pub struct TcpStreamAdapter {
    inner: TcpStream,
}

impl TcpStreamAdapter {
    /// Wraps a Tokio TCP stream.
    pub fn new(inner: TcpStream) -> Self {
        Self { inner }
    }

    /// Returns a shared reference to the underlying Tokio TCP stream.
    pub fn inner(&self) -> &TcpStream {
        &self.inner
    }

    /// Returns a mutable reference to the underlying Tokio TCP stream.
    pub fn inner_mut(&mut self) -> &mut TcpStream {
        &mut self.inner
    }

    /// Unwraps and returns the underlying Tokio TCP stream.
    pub fn into_inner(self) -> TcpStream {
        self.inner
    }
}

impl AsyncRead for TcpStreamAdapter {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for TcpStreamAdapter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

impl Ordering for TcpStreamAdapter {}
