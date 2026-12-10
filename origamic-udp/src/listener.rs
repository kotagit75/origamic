use std::{collections::HashMap, io, net::SocketAddr, pin::Pin, sync::Arc};

use origamic_core::factory::Listener;
use tokio::{net::UdpSocket, sync::mpsc};

use crate::stream::{MAX_DATAGRAM_SIZE, UdpStream};

const PEER_QUEUE_SIZE: usize = 128;

/// UDP listener that presents each remote endpoint as an incoming stream.
///
/// The listener owns one socket and routes datagrams by their source address.
/// A new stream is returned on the first datagram from each peer; subsequent
/// datagrams are queued for that stream.
pub struct UdpListener {
    pub(crate) socket: Option<Arc<UdpSocket>>,
    peers: HashMap<SocketAddr, mpsc::Sender<Vec<u8>>>,
}

impl UdpListener {
    pub(crate) fn new(socket: Option<UdpSocket>) -> Self {
        Self {
            socket: socket.map(Arc::new),
            peers: HashMap::new(),
        }
    }

    /// Returns the bound address, or an error if listening is disabled.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        match &self.socket {
            Some(socket) => socket.local_addr(),
            None => Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "UDP listener is not configured",
            )),
        }
    }
}

impl Listener for UdpListener {
    type Stream = UdpStream;
    type Address = SocketAddr;

    fn accept(
        &mut self,
    ) -> Pin<
        Box<
            dyn std::future::Future<Output = io::Result<(Self::Stream, Option<Self::Address>)>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            let Some(socket) = self.socket.clone() else {
                return std::future::pending().await;
            };
            let mut packet = vec![0; MAX_DATAGRAM_SIZE];

            loop {
                let (length, peer_addr) = socket.recv_from(&mut packet).await?;
                packet.truncate(length);
                self.peers.retain(|_, sender| !sender.is_closed());

                if let Some(sender) = self.peers.get(&peer_addr).cloned() {
                    match sender.try_send(packet) {
                        Ok(()) | Err(mpsc::error::TrySendError::Full(_)) => {
                            packet = vec![0; MAX_DATAGRAM_SIZE];
                            continue;
                        }
                        Err(mpsc::error::TrySendError::Closed(closed_packet)) => {
                            packet = closed_packet;
                            self.peers.remove(&peer_addr);
                        }
                    }
                }

                let (sender, receiver) = mpsc::channel(PEER_QUEUE_SIZE);
                sender
                    .send(packet)
                    .await
                    .map_err(|_| io::Error::other("new UDP peer stream was dropped"))?;
                self.peers.insert(peer_addr, sender);

                return Ok((
                    UdpStream::incoming(socket, peer_addr, receiver),
                    Some(peer_addr),
                ));
            }
        })
    }
}
