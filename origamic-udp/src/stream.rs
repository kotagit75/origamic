use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::UdpSocket,
    sync::mpsc,
};

pub(crate) const MAX_DATAGRAM_SIZE: usize = 65_535;

enum UdpReceiver {
    Connected,
    Incoming(mpsc::Receiver<Vec<u8>>),
}

/// A byte-stream adapter that carries each write in a single UDP datagram.
///
/// UDP does not guarantee delivery, uniqueness, or ordering. Reads preserve
/// datagram payload bytes, buffering any bytes that do not fit in the caller's
/// read buffer. The byte-stream API does not expose datagram boundaries.
/// Writes larger than the platform's UDP payload limit fail with the socket's
/// I/O error.
pub struct UdpStream {
    socket: Arc<UdpSocket>,
    peer_addr: SocketAddr,
    receiver: UdpReceiver,
    packet: Vec<u8>,
    packet_offset: usize,
}

impl UdpStream {
    pub(crate) fn connected(socket: UdpSocket, peer_addr: SocketAddr) -> Self {
        Self {
            socket: Arc::new(socket),
            peer_addr,
            receiver: UdpReceiver::Connected,
            packet: Vec::new(),
            packet_offset: 0,
        }
    }

    pub(crate) fn incoming(
        socket: Arc<UdpSocket>,
        peer_addr: SocketAddr,
        receiver: mpsc::Receiver<Vec<u8>>,
    ) -> Self {
        Self {
            socket,
            peer_addr,
            receiver: UdpReceiver::Incoming(receiver),
            packet: Vec::new(),
            packet_offset: 0,
        }
    }

    /// Returns the local address of the underlying socket.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    /// Returns the remote address associated with this stream.
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer_addr
    }

    fn copy_buffered_packet(&mut self, buf: &mut ReadBuf<'_>) {
        let remaining = &self.packet[self.packet_offset..];
        let count = remaining.len().min(buf.remaining());
        buf.put_slice(&remaining[..count]);
        self.packet_offset += count;
        if self.packet_offset == self.packet.len() {
            self.packet.clear();
            self.packet_offset = 0;
        }
    }
}

impl AsyncRead for UdpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        if self.packet_offset < self.packet.len() {
            self.copy_buffered_packet(buf);
            return Poll::Ready(Ok(()));
        }

        match &mut self.receiver {
            UdpReceiver::Connected => {
                let socket = Arc::clone(&self.socket);
                self.packet.resize(MAX_DATAGRAM_SIZE, 0);
                let result = {
                    let mut packet_buf = ReadBuf::new(&mut self.packet);
                    match Pin::new(socket.as_ref()).poll_recv(cx, &mut packet_buf) {
                        Poll::Pending => None,
                        Poll::Ready(Ok(())) => Some(Ok(packet_buf.filled().len())),
                        Poll::Ready(Err(error)) => Some(Err(error)),
                    }
                };
                match result {
                    None => {
                        self.packet.clear();
                        return Poll::Pending;
                    }
                    Some(Err(error)) => {
                        self.packet.clear();
                        return Poll::Ready(Err(error));
                    }
                    Some(Ok(length)) => self.packet.truncate(length),
                }
            }
            UdpReceiver::Incoming(receiver) => match Pin::new(receiver).poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(Ok(())),
                Poll::Ready(Some(packet)) => self.packet = packet,
            },
        }

        self.packet_offset = 0;
        if self.packet.is_empty() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "empty UDP datagram cannot be represented as stream bytes",
            )));
        }

        self.copy_buffered_packet(buf);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for UdpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = match &self.receiver {
            UdpReceiver::Connected => Pin::new(self.socket.as_ref()).poll_send(cx, buf),
            UdpReceiver::Incoming(_) => {
                Pin::new(self.socket.as_ref()).poll_send_to(cx, buf, self.peer_addr)
            }
        };
        match result {
            Poll::Ready(Ok(length)) => Poll::Ready(Ok(length)),
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
