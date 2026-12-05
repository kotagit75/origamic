//! Bidirectional stream adapter implementing ordered, retransmitted delivery.

use futures::{SinkExt, StreamExt};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio_util::codec::Framed;

use crate::ordering::packet::PacketCodec;
use crate::ordering::state::{Action, OrderingState};
use crate::ordering::r#trait::Ordering;

const MAX_PACKET_DATA: usize = 1024;
const RETRANSMIT_INTERVAL: std::time::Duration = std::time::Duration::from_millis(200);

/// Background protocol session that transfers data between a lower stream and
/// the upper side of an [`OrderingStream`].
pub struct OrderingSession<S> {
    framed: Framed<S, PacketCodec>,
    duplex_stream: DuplexStream,
    state: OrderingState,
}

impl<S> OrderingSession<S>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    /// Creates a session over `stream`, connected to the upper-side duplex end.
    pub fn new(stream: S, duplex_stream: DuplexStream) -> Self {
        Self {
            framed: Framed::new(stream, PacketCodec),
            duplex_stream,
            state: OrderingState::new(),
        }
    }

    /// Runs packet receive, data forwarding, and retransmission until closure.
    pub async fn run_loop(mut self) {
        let mut buf = [0u8; MAX_PACKET_DATA];
        let mut local_eof = false;
        let mut retransmit = tokio::time::interval(RETRANSMIT_INTERVAL);
        retransmit.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        retransmit.tick().await;

        loop {
            if local_eof && !self.state.has_unacknowledged() {
                let _ = self.framed.close().await;
                break;
            }

            tokio::select! {
                result = self.framed.next() => {
                    match result {
                        Some(Ok(packet)) => {
                            let actions = self.state.on_network_packet(packet);
                            self.execute_actions(actions).await;
                        }
                        Some(Err(_)) => break,
                        None => break,
                    }
                }

                result = self.duplex_stream.read(&mut buf), if !local_eof && self.state.can_send() => {
                    match result {
                        Ok(0) => local_eof = true,
                        Ok(n) => {
                            let payload = buf[..n].to_vec();
                            let actions = self.state.on_data(payload);
                            self.execute_actions(actions).await;
                        },
                        Err(_) => break
                    }
                }

                _ = retransmit.tick(), if self.state.has_unacknowledged() => {
                    let actions = self.state.retransmit_unacknowledged();
                    self.execute_actions(actions).await;
                }
            }
        }
    }

    async fn execute_actions(&mut self, actions: Vec<Action>) {
        for action in actions {
            match action {
                Action::SendToUpper(data) => {
                    if self.duplex_stream.write_all(&data).await.is_err() {
                        return;
                    }
                }
                Action::SendToNetwork(packet) => {
                    let _ = self.framed.send(packet).await;
                }
            }
        }
    }
}

/// Bidirectional I/O stream that preserves byte order and retransmits lost
/// ordering packets.
///
/// Constructing this adapter starts a background task that exchanges
/// length-delimited [`Packet`](super::packet::Packet)s with the peer. Data is
/// delivered to the application in sequence order. The implementation uses
/// bounded send and receive windows; it is intended to provide ordering above
/// the lower stream, not to expose packet-level control to the application.
pub struct OrderingStream {
    inner: DuplexStream,
}

impl OrderingStream {
    /// Wraps a lower bidirectional stream with ordering behavior.
    ///
    /// The background session starts immediately. Dropping the returned
    /// stream closes its upper-side connection and lets the session shut down
    /// after outstanding packets are acknowledged or the lower stream ends.
    pub fn new<S>(stream: S) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (client_io, worker_io) = tokio::io::duplex(8192);

        let session = OrderingSession::new(stream, worker_io);
        tokio::spawn(async move {
            session.run_loop().await;
        });

        Self { inner: client_io }
    }
}

impl Ordering for OrderingStream {}

impl AsyncRead for OrderingStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for OrderingStream {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn ordering_stream_transfers_large_payload_in_bounded_packets() {
        let (left, right) = tokio::io::duplex(64 * 1024);
        let mut left = OrderingStream::new(left);
        let mut right = OrderingStream::new(right);
        let payload = vec![0x5a; 32 * 1024];

        let write = tokio::spawn(async move {
            left.write_all(&payload).await.unwrap();
            left.shutdown().await.unwrap();
        });

        let mut received = vec![0; 32 * 1024];
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            right.read_exact(&mut received),
        )
        .await
        .expect("ordering stream read timed out")
        .unwrap();
        assert_eq!(received, vec![0x5a; 32 * 1024]);
        assert_eq!(right.read(&mut [0u8; 1]).await.unwrap(), 0);
        write.await.unwrap();
    }
}
