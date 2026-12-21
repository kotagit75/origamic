//! Adapts a bounded message sink into a byte-stream write half.

#[cfg(test)]
mod tests;

use std::{
    collections::VecDeque,
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
};

use tokio::{
    io::AsyncWrite,
    sync::{mpsc, oneshot},
};

/// Converts byte chunks and shutdown into messages understood by a consumer.
///
/// The consumer signals completion by sending on `done`, and reports failure
/// by dropping it. Completion need not imply remote delivery.
pub trait MessageEncoder: Send + Unpin {
    /// The message delivered to the consumer.
    type Message: Send + 'static;

    /// Creates a message for a nonempty prefix of `data`.
    ///
    /// Returns the message and the number of input bytes consumed, which must
    /// be between one and `data.len()`. Called only after capacity is reserved.
    fn data(
        &mut self,
        data: &[u8],
        done: oneshot::Sender<()>,
    ) -> io::Result<(Self::Message, usize)>;

    /// Creates the message that terminates the write side.
    fn close(&mut self, done: oneshot::Sender<()>) -> io::Result<Self::Message>;
}

type Reservation<M> =
    Pin<Box<dyn Future<Output = Result<mpsc::OwnedPermit<M>, mpsc::error::SendError<()>>> + Send>>;

/// A bounded write half whose framing and message type are supplied by a codec.
///
/// `write` completes when a message is placed in the local queue. A rejected
/// message is reported on the next write, flush, or shutdown. `flush` waits for
/// completion of every locally queued message, not necessarily remote receipt.
pub struct MessageWriter<C: MessageEncoder> {
    encoder: C,
    sender: mpsc::Sender<C::Message>,
    reserve: Option<Reservation<C::Message>>,
    pending: VecDeque<oneshot::Receiver<()>>,
    max_pending: usize,
    closing: bool,
    closed: bool,
    failed: bool,
}

impl<C: MessageEncoder> MessageWriter<C> {
    /// Creates a writer with a nonzero bound on outstanding completions.
    pub fn new(
        encoder: C,
        sender: mpsc::Sender<C::Message>,
        max_pending: usize,
    ) -> io::Result<Self> {
        if max_pending == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_pending must be nonzero",
            ));
        }
        Ok(Self {
            encoder,
            sender,
            reserve: None,
            pending: VecDeque::new(),
            max_pending,
            closing: false,
            closed: false,
            failed: false,
        })
    }

    /// Whether a close message has already entered the consumer queue.
    pub fn close_queued(&self) -> bool {
        self.closing
    }

    /// Whether the close message has been acknowledged locally.
    pub fn is_closed(&self) -> bool {
        self.closed
    }

    fn poll_completions(&mut self, cx: &mut Context<'_>, wait_all: bool) -> Poll<io::Result<()>> {
        if self.failed {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "message dispatch failed",
            )));
        }
        while let Some(done) = self.pending.front_mut() {
            match Pin::new(done).poll(cx) {
                Poll::Ready(Ok(())) => {
                    self.pending.pop_front();
                }
                Poll::Ready(Err(_)) => {
                    self.failed = true;
                    self.pending.clear();
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "message dispatch failed",
                    )));
                }
                Poll::Pending => {
                    return if wait_all || self.pending.len() >= self.max_pending {
                        Poll::Pending
                    } else {
                        Poll::Ready(Ok(()))
                    };
                }
            }
        }
        Poll::Ready(Ok(()))
    }

    fn poll_reserve(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<mpsc::OwnedPermit<C::Message>>> {
        if self.reserve.is_none() {
            self.reserve = Some(Box::pin(self.sender.clone().reserve_owned()));
        }
        match self
            .reserve
            .as_mut()
            .expect("reservation initialized")
            .as_mut()
            .poll(cx)
        {
            Poll::Ready(Ok(permit)) => {
                self.reserve = None;
                Poll::Ready(Ok(permit))
            }
            Poll::Ready(Err(_)) => {
                self.reserve = None;
                self.failed = true;
                Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "message channel closed",
                )))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<C: MessageEncoder> AsyncWrite for MessageWriter<C> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.closing || self.closed {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "message writer is shut down",
            )));
        }
        match self.poll_completions(cx, false) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
            Poll::Pending => return Poll::Pending,
        }
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let permit = match self.poll_reserve(cx) {
            Poll::Ready(Ok(permit)) => permit,
            Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
            Poll::Pending => return Poll::Pending,
        };
        let (done, completion) = oneshot::channel();
        let (message, consumed) = match self.encoder.data(data, done) {
            Ok(encoded) => encoded,
            Err(error) => {
                self.failed = true;
                return Poll::Ready(Err(error));
            }
        };
        if consumed == 0 || consumed > data.len() {
            self.failed = true;
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "encoder returned an invalid byte count",
            )));
        }
        self.pending.push_back(completion);
        permit.send(message);
        Poll::Ready(Ok(consumed))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_completions(cx, true)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.closed {
            return Poll::Ready(Ok(()));
        }
        match self.poll_completions(cx, true) {
            Poll::Ready(Ok(())) => {}
            other => return other,
        }
        if !self.closing {
            let permit = match self.poll_reserve(cx) {
                Poll::Ready(Ok(permit)) => permit,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => return Poll::Pending,
            };
            let (done, completion) = oneshot::channel();
            let message = match self.encoder.close(done) {
                Ok(message) => message,
                Err(error) => {
                    self.failed = true;
                    return Poll::Ready(Err(error));
                }
            };
            self.pending.push_back(completion);
            self.closing = true;
            permit.send(message);
        }
        match self.poll_completions(cx, true) {
            Poll::Ready(Ok(())) => {
                self.closed = true;
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}
