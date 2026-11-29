use origamic::{
    core::{
        builder::NetworkBuilder, id::OMNI_NETWORK_ID, ordered::factory::OrderedFactory,
        overlay::builder::OverlayContextBuilder,
    },
    noise::{NoiseFactory, NoiseIdentity},
    tcp::factory::TcpFactory,
};
use tokio::io;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let builder = OverlayContextBuilder::new()
        .network_id(OMNI_NETWORK_ID)
        .lower_peers(vec!["127.0.0.1:8081".parse()?]);
    let builder2 = OverlayContextBuilder::new().network_id(OMNI_NETWORK_ID);
    let noise_identity = NoiseIdentity::generate()?;
    let context = NetworkBuilder::new(TcpFactory::listening("127.0.0.1:8080".parse()?))
        .overlay(builder)
        .layer(async |inner| Ok(OrderedFactory::new(inner)))
        .layer(async |inner| Ok(NoiseFactory::new(inner, noise_identity)))
        .overlay_with_peer_discovery(builder2)
        .build()
        .await?;

    println!("Server Addr: {}", context.address());

    let mut listener = context.listen();

    loop {
        let (stream, addr) = listener.accept().await?;
        println!("Accepted connection from {}", addr);

        tokio::spawn(async move {
            let (mut reader, mut writer) = io::split(stream);
            if io::copy(&mut reader, &mut writer).await.is_err() {
                eprintln!("echo stream io copy failed");
            }
        });
    }
}
