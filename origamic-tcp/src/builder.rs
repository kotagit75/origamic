use std::{future::Ready, io, net::SocketAddr};

use origamic_core::builder::NetworkBuilder;

use crate::factory::TcpFactory;

pub trait TcpFactoryBuilderExt {
    fn tcp(bind_addr: SocketAddr) -> NetworkBuilder<Ready<io::Result<TcpFactory>>>;
}

impl TcpFactoryBuilderExt for NetworkBuilder<Ready<io::Result<TcpFactory>>> {
    fn tcp(bind_addr: SocketAddr) -> NetworkBuilder<Ready<io::Result<TcpFactory>>> {
        NetworkBuilder::new(TcpFactory::listening(bind_addr))
    }
}
