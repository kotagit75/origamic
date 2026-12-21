//! Presents authenticated gossip messages as a [`Factory`].
//!
//! Receive: every locally deliverable message (broadcast or addressed to this
//! node) becomes one stream holding the message payload, with the sender as
//! its address. Relay, deduplication and verification stay in the gossip node.
//! Send: `connect(recipient)` returns a stream whose written bytes are sent as
//! one message when the stream is shut down; shutdown completes after the
//! local fanout acknowledgement, not remote delivery.

use std::{
    future::Future,
    io,
    pin::Pin,
    sync::Mutex,
    task::{Context, Poll},
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf, duplex},
    sync::{mpsc, oneshot},
};

use crate::{
    factory::{Factory, Listener},
    gossip::node::OutgoingLocalMessage,
    overlay::{address::OverlayAddress, message::GossipMessage},
};

const MAX_OUTBOUND: u64 = 64 * 1024;

/// Outbound message stream. `shutdown` sends the written bytes and waits for
/// the local fanout acknowledgement; it fails if the message was rejected.
pub struct OutboundMessage {
    inner: DuplexStream,
    sent: oneshot::Receiver<bool>,
}

impl AsyncRead for OutboundMessage {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for OutboundMessage {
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
        match Pin::new(&mut self.inner).poll_shutdown(cx) {
            Poll::Ready(Ok(())) => {}
            other => return other,
        }
        match Pin::new(&mut self.sent).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(true)) => Poll::Ready(Ok(())),
            Poll::Ready(_) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "gossip message rejected",
            ))),
        }
    }
}

pub struct GossipMessageFactory {
    local: OverlayAddress,
    incoming: Mutex<Option<mpsc::Receiver<GossipMessage>>>,
    outgoing: mpsc::Sender<OutgoingLocalMessage>,
}

impl GossipMessageFactory {
    pub fn new(
        local: OverlayAddress,
        incoming: mpsc::Receiver<GossipMessage>,
        outgoing: mpsc::Sender<OutgoingLocalMessage>,
    ) -> Self {
        Self {
            local,
            incoming: Mutex::new(Some(incoming)),
            outgoing,
        }
    }
}

pub struct GossipMessageListener {
    local: OverlayAddress,
    incoming: mpsc::Receiver<GossipMessage>,
}

impl Listener for GossipMessageListener {
    type Stream = OutboundMessage;
    type Address = OverlayAddress;

    fn accept(
        &mut self,
    ) -> Pin<
        Box<dyn Future<Output = io::Result<(OutboundMessage, Option<OverlayAddress>)>> + Send + '_>,
    > {
        Box::pin(async move {
            loop {
                let message = self.incoming.recv().await.ok_or_else(|| {
                    io::Error::new(io::ErrorKind::BrokenPipe, "gossip service stopped")
                })?;
                if message.recipient.is_some_and(|target| target != self.local) {
                    continue;
                }
                let (mut tx, rx) = duplex(message.payload.len().max(1));
                tx.write_all(&message.payload).await?;
                // Inbound streams are read-only; shutdown has nothing to wait for.
                let (ack, sent) = oneshot::channel();
                let _ = ack.send(true);
                return Ok((OutboundMessage { inner: rx, sent }, Some(message.sender)));
            }
        })
    }
}

impl Factory for GossipMessageFactory {
    type Stream = OutboundMessage;
    type Listener = GossipMessageListener;
    type Address = OverlayAddress;

    fn connect(
        &self,
        recipient: OverlayAddress,
    ) -> Pin<Box<dyn Future<Output = io::Result<OutboundMessage>> + Send>> {
        let outgoing = self.outgoing.clone();
        Box::pin(async move {
            let (user, inner) = duplex(8192);
            let (ack, sent) = oneshot::channel();
            tokio::spawn(async move {
                let mut payload = Vec::new();
                if inner
                    .take(MAX_OUTBOUND)
                    .read_to_end(&mut payload)
                    .await
                    .is_err()
                {
                    return;
                }
                let (done, completion) = oneshot::channel();
                let message = OutgoingLocalMessage::to_with_done(recipient, payload, done);
                let accepted = outgoing.send(message).await.is_ok() && completion.await.is_ok();
                let _ = ack.send(accepted);
            });
            Ok(OutboundMessage { inner: user, sent })
        })
    }

    /// The listener can be taken once; the bind address is ignored.
    fn listen(
        &self,
        _bind: Option<OverlayAddress>,
    ) -> Pin<Box<dyn Future<Output = io::Result<Self::Listener>> + Send>> {
        let taken = self.incoming.lock().unwrap().take();
        let local = self.local;
        Box::pin(async move {
            taken
                .map(|incoming| GossipMessageListener { local, incoming })
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::AddrInUse, "gossip messages already taken")
                })
        })
    }

    fn address(&self) -> Option<OverlayAddress> {
        Some(self.local)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::overlay::address::Keypair;
    use uuid::Uuid;

    fn message(
        sender: OverlayAddress,
        recipient: Option<OverlayAddress>,
        payload: &[u8],
    ) -> GossipMessage {
        GossipMessage {
            network_id: Uuid::nil(),
            id: Uuid::new_v4(),
            sender,
            recipient,
            payload: payload.to_vec(),
            ttl: 1,
            signature: vec![],
            is_control: false,
        }
    }

    #[tokio::test]
    async fn receives_local_messages_and_sends_on_shutdown() {
        let local = Keypair::generate().address;
        let peer = Keypair::generate().address;
        let other = Keypair::generate().address;
        let (in_tx, in_rx) = mpsc::channel(4);
        let (out_tx, mut out_rx) = mpsc::channel(4);
        let factory = GossipMessageFactory::new(local, in_rx, out_tx);
        assert_eq!(factory.address(), Some(local));
        let mut listener = factory.listen(None).await.unwrap();
        assert!(factory.listen(None).await.is_err());

        in_tx
            .send(message(peer, Some(other), b"skip"))
            .await
            .unwrap();
        in_tx.send(message(peer, Some(local), b"hi")).await.unwrap();
        in_tx.send(message(peer, None, b"all")).await.unwrap();
        for expected in [&b"hi"[..], b"all"] {
            let (mut s, a) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            s.read_to_end(&mut bytes).await.unwrap();
            assert_eq!((bytes.as_slice(), a), (expected, Some(peer)));
        }

        let mut s = factory.connect(peer).await.unwrap();
        s.write_all(b"out").await.unwrap();
        let shutdown = tokio::spawn(async move { s.shutdown().await });
        let mut sent = out_rx.recv().await.unwrap();
        assert_eq!(
            (sent.recipient, sent.payload.as_slice()),
            (Some(peer), &b"out"[..])
        );
        sent.done_tx.take().unwrap().send(()).unwrap();
        shutdown.await.unwrap().unwrap();

        let mut s = factory.connect(peer).await.unwrap();
        s.write_all(b"x").await.unwrap();
        let shutdown = tokio::spawn(async move { s.shutdown().await });
        drop(out_rx.recv().await.unwrap());
        assert!(shutdown.await.unwrap().is_err());
    }
}
