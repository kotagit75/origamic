use std::{future::Ready, io, net::SocketAddr};

use origamic_core::builder::NetworkBuilder;

use crate::factory::UdpFactory;

/// Extension trait for constructing a network builder with a UDP factory.
pub trait UdpFactoryBuilderExt {
    /// Creates a network builder that listens on `bind_addr` using UDP.
    fn udp(bind_addr: SocketAddr) -> NetworkBuilder<Ready<io::Result<UdpFactory>>>;
}

impl UdpFactoryBuilderExt for NetworkBuilder<Ready<io::Result<UdpFactory>>> {
    fn udp(bind_addr: SocketAddr) -> NetworkBuilder<Ready<io::Result<UdpFactory>>> {
        NetworkBuilder::new(UdpFactory::listening(bind_addr))
    }
}
