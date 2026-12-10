use std::{io, time::Duration};

use origamic_core::builder::NetworkBuilder;
use origamic_core::discovery::PeerDiscovery;
use origamic_core::factory::{Factory, Listener};
use origamic_core::ordering::builder::OrderingFactoryBuilderExt;
use origamic_core::ordering::factory::{OrderingFactory, OrderingFactoryExt};
use origamic_core::ordering::r#trait::Ordering;
use origamic_core::overlay::{
    address::Keypair, builder::OverlayBuilderExt, context::OverlayContext,
};
use origamic_udp::builder::UdpFactoryBuilderExt;
use origamic_udp::factory::UdpFactory;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

#[tokio::test]
async fn listener_demultiplexes_datagrams_and_supports_replies() -> io::Result<()> {
    let factory = UdpFactory::new();
    let mut listener = factory.listen(Some("127.0.0.1:0".parse().unwrap())).await?;
    let listener_addr = listener.local_addr()?;
    let mut client = factory.connect(listener_addr).await?;
    let client_addr = client.local_addr()?;

    client.write_all(b"first datagram").await?;

    let (mut peer, observed_addr) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .map_err(io::Error::other)??;
    assert_eq!(observed_addr, Some(client_addr));
    assert_eq!(peer.peer_addr(), client_addr);

    let mut first = [0; 6];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut first))
        .await
        .map_err(io::Error::other)??;
    assert_eq!(&first, b"first ");
    let mut remainder = [0; 8];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut remainder))
        .await
        .map_err(io::Error::other)??;
    assert_eq!(&remainder, b"datagram");

    peer.write_all(b"reply").await?;
    let mut reply = [0; 5];
    tokio::time::timeout(Duration::from_secs(2), client.read_exact(&mut reply))
        .await
        .map_err(io::Error::other)??;
    assert_eq!(&reply, b"reply");

    let listener_task = tokio::spawn(async move { while listener.accept().await.is_ok() {} });
    client.write_all(b"second").await?;
    let mut second = [0; 6];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut second))
        .await
        .map_err(io::Error::other)??;
    listener_task.abort();
    assert_eq!(&second, b"second");

    Ok(())
}

#[tokio::test]
async fn ordering_factory_can_wrap_udp_factory() -> io::Result<()> {
    fn assert_ordering<T: Ordering>() {}
    assert_ordering::<<OrderingFactory<UdpFactory> as Factory>::Stream>();

    let reservation = std::net::UdpSocket::bind("127.0.0.1:0")?;
    let server_addr = reservation.local_addr()?;
    drop(reservation);

    let server = OrderingFactory::new(UdpFactory::new());
    let client = OrderingFactory::new(UdpFactory::new());
    let mut listener = server.listen(Some(server_addr)).await?;
    let client_stream = client.connect(server_addr).await?;
    let mut client_stream = client_stream;
    let payload = vec![0x5a; 32 * 1024];
    let expected = payload.clone();
    let writer = tokio::spawn(async move {
        client_stream.write_all(&payload).await?;
        client_stream.flush().await
    });

    let (server_stream, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
        .await
        .map_err(io::Error::other)??;

    let mut server_stream = server_stream;

    let mut received = vec![0; expected.len()];
    tokio::time::timeout(
        Duration::from_secs(5),
        server_stream.read_exact(&mut received),
    )
    .await
    .map_err(io::Error::other)??;
    writer.await.map_err(io::Error::other)??;
    assert_eq!(received, expected);

    Ok(())
}

#[tokio::test]
async fn ordered_udp_factory_carries_overlay_traffic() -> io::Result<()> {
    let addr_a = free_udp_addr()?;
    let addr_b = free_udp_addr()?;
    let network_id = Uuid::from_u128(0x5544);
    let factory_a = Arc::new(OrderingFactory::new(UdpFactory::listening(addr_a)));
    let factory_b = Arc::new(OrderingFactory::new(UdpFactory::listening(addr_b)));

    let node_a =
        OverlayContext::try_new(network_id, Keypair::generate(), factory_a, vec![addr_b]).await?;
    let node_b =
        OverlayContext::try_new(network_id, Keypair::generate(), factory_b, vec![addr_a]).await?;

    tokio::time::timeout(Duration::from_secs(8), async {
        while !node_a.known_peers().contains(&node_b.address())
            || !node_b.known_peers().contains(&node_a.address())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(io::Error::other)?;

    let mut listener = node_b.listen();
    let mut sender = node_a.connect(node_b.address()).await?;
    let payload = vec![0x6b; 8 * 1024];
    sender.write_all(&payload).await?;

    let (mut receiver, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .map_err(io::Error::other)??;
    let mut received = vec![0; payload.len()];
    tokio::time::timeout(Duration::from_secs(10), receiver.read_exact(&mut received))
        .await
        .map_err(io::Error::other)??;
    assert_eq!(received, payload);

    Ok(())
}

#[tokio::test]
async fn ordered_udp_network_builder_connects_overlay_peers() -> io::Result<()> {
    let addr_a = free_udp_addr()?;
    let addr_b = free_udp_addr()?;
    let network_id = Uuid::from_u128(0x5545);

    let node_a = NetworkBuilder::udp(addr_a)
        .ordering()
        .overlay(|builder| builder.network_id(network_id).lower_peers(vec![addr_b]))
        .build()
        .await?;
    let node_b = NetworkBuilder::udp(addr_b)
        .ordering()
        .overlay(|builder| builder.network_id(network_id).lower_peers(vec![addr_a]))
        .build()
        .await?;

    tokio::time::timeout(Duration::from_secs(8), async {
        while !node_a.known_peers().contains(&node_b.address())
            || !node_b.known_peers().contains(&node_a.address())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(io::Error::other)?;

    let mut listener = node_b.listen();
    let mut sender = node_a.connect(node_b.address()).await?;
    sender.write_all(b"builder-to-builder").await?;

    let (mut receiver, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .map_err(io::Error::other)??;
    let mut received = [0; 18];
    tokio::time::timeout(Duration::from_secs(10), receiver.read_exact(&mut received))
        .await
        .map_err(io::Error::other)??;
    assert_eq!(&received, b"builder-to-builder");

    receiver.write_all(b"reply-from-ordered-udp").await?;
    let mut reply = [0; 22];
    tokio::time::timeout(Duration::from_secs(10), sender.read_exact(&mut reply))
        .await
        .map_err(io::Error::other)??;
    assert_eq!(&reply, b"reply-from-ordered-udp");
    Ok(())
}

fn free_udp_addr() -> io::Result<std::net::SocketAddr> {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0")?;
    socket.local_addr()
}
