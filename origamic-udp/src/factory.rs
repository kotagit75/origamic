//! UDP-backed implementation of the [`Factory`] trait.
//!
//! [`UdpFactory`] carries each stream write in a UDP datagram. UDP does not
//! provide reliable delivery or ordering.
//!
//! [`Factory`]: origamic_core::factory::Factory

use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    pin::Pin,
};

use origamic_core::factory::Factory;
use tokio::net::UdpSocket;

use crate::{listener::UdpListener, stream::UdpStream};

/// A [`Factory`] implementation that uses UDP datagrams as its transport.
///
/// The factory can be used outbound-only with [`new`](Self::new), or
/// configured to bind a listener with [`listening`](Self::listening). It
/// adapts datagrams to the core byte-stream interface but does not add
/// retransmission, duplicate suppression, or ordering.
#[derive(Clone, Copy, Debug, Default)]
pub struct UdpFactory {
    bind_addr: Option<SocketAddr>,
}

impl UdpFactory {
    /// Creates an outbound-only factory with no pre-configured bind address.
    pub fn new() -> Self {
        Self { bind_addr: None }
    }

    /// Creates a factory that binds a UDP listener at `bind_addr`.
    pub fn listening(bind_addr: SocketAddr) -> Self {
        Self {
            bind_addr: Some(bind_addr),
        }
    }

    /// Returns the pre-configured bind address, if any.
    pub fn bind_addr(&self) -> Option<SocketAddr> {
        self.bind_addr
    }
}

impl Factory for UdpFactory {
    type Stream = UdpStream;
    type Listener = UdpListener;
    type Address = SocketAddr;

    fn connect(
        &self,
        addr: Self::Address,
    ) -> Pin<Box<dyn std::future::Future<Output = std::io::Result<Self::Stream>> + Send>> {
        Box::pin(async move {
            let bind_addr = match addr.ip() {
                IpAddr::V4(_) => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
                IpAddr::V6(_) => SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0),
            };
            let socket = UdpSocket::bind(bind_addr).await?;
            socket.connect(addr).await?;
            Ok(UdpStream::connected(socket, addr))
        })
    }

    fn listen(
        &self,
        bind_addr: Option<Self::Address>,
    ) -> Pin<Box<dyn std::future::Future<Output = std::io::Result<Self::Listener>> + Send>> {
        let target_addr = self.bind_addr.or(bind_addr);
        Box::pin(async move {
            let socket = match target_addr {
                Some(addr) => Some(UdpSocket::bind(addr).await?),
                None => None,
            };
            Ok(UdpListener::new(socket))
        })
    }

    fn address(&self) -> Option<Self::Address> {
        self.bind_addr
    }
}
