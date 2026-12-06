use std::{
    pin::Pin,
    task::{Context, Poll},
};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::{ordering::r#trait::Ordering, stream::IoStream};

/// Bidirectional stream wrapper that traces the number of bytes read and
/// written without logging their contents.
pub struct LoggingStream<S: IoStream + Unpin> {
    inner: S,
}

impl<S: IoStream + Unpin> LoggingStream<S> {
    /// Wraps `inner` with read/write tracing.
    pub fn new(inner: S) -> Self {
        Self { inner }
    }
}

impl<S: IoStream + Unpin + Ordering> Ordering for LoggingStream<S> {}

impl<S: IoStream + Unpin> AsyncRead for LoggingStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let filled_before = buf.filled().len();
        let result = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &result {
            tracing::trace!(
                direction = "read",
                bytes = buf.filled().len() - filled_before,
                "stream I/O"
            );
        }
        result
    }
}

impl<S: IoStream + Unpin> AsyncWrite for LoggingStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(bytes)) = &result {
            tracing::trace!(direction = "write", bytes = *bytes, "stream I/O");
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    use super::*;

    #[tokio::test]
    async fn transparently_forwards_bidirectional_data_and_eof() {
        let (left, right) = duplex(64);
        let mut left = LoggingStream::new(left);
        let mut right = LoggingStream::new(right);

        left.write_all(b"outbound").await.unwrap();
        left.flush().await.unwrap();
        let mut received = [0; 8];
        right.read_exact(&mut received).await.unwrap();
        assert_eq!(&received, b"outbound");

        right.write_all(b"inbound").await.unwrap();
        right.flush().await.unwrap();
        let mut received = [0; 7];
        left.read_exact(&mut received).await.unwrap();
        assert_eq!(&received, b"inbound");

        left.shutdown().await.unwrap();
        let mut byte = [0];
        assert_eq!(right.read(&mut byte).await.unwrap(), 0);
    }
}
