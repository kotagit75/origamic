//! Adapts a bounded byte-chunk channel into an asynchronous read half.

#[cfg(test)]
mod tests;

use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
};

use tokio::{
    io::{AsyncRead, ReadBuf},
    sync::{mpsc, oneshot},
};

/// Reads chunks in channel order, preserving bytes across partial reads.
///
/// Once all queued chunks are consumed, a supplied failure is returned before
/// EOF. Dropping the failure sender means a normal end of stream.
pub struct ChannelReader {
    incoming: mpsc::Receiver<Vec<u8>>,
    failure: Option<oneshot::Receiver<io::Error>>,
    leftover: Vec<u8>,
}

impl ChannelReader {
    /// Creates a reader from its single-owner queue and terminal-error channel.
    pub fn new(incoming: mpsc::Receiver<Vec<u8>>, failure: oneshot::Receiver<io::Error>) -> Self {
        Self {
            incoming,
            failure: Some(failure),
            leftover: Vec::new(),
        }
    }
}

impl AsyncRead for ChannelReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buffer.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        loop {
            if !self.leftover.is_empty() {
                let count = self.leftover.len().min(buffer.remaining());
                buffer.put_slice(&self.leftover[..count]);
                self.leftover.drain(..count);
                return Poll::Ready(Ok(()));
            }
            match self.incoming.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(data)) => self.leftover = data,
                Poll::Ready(None) => {
                    if let Some(failure) = &mut self.failure {
                        match Pin::new(failure).poll(cx) {
                            Poll::Pending => return Poll::Pending,
                            Poll::Ready(Ok(error)) => {
                                self.failure = None;
                                return Poll::Ready(Err(error));
                            }
                            Poll::Ready(Err(_)) => self.failure = None,
                        }
                    }
                    return Poll::Ready(Ok(()));
                }
            }
        }
    }
}
