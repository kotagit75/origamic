use origamic::prelude::*;
use tokio::io;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let peers = vec!["127.0.0.1:8081".parse()?];
    let context = NetworkBuilder::new(TcpFactory::listening("127.0.0.1:8080".parse()?))
        .overlay(|b| b.omni().lower_peers(peers))
        .ordering()
        .noise(NoiseIdentity::generate()?)
        .overlay_discovery(|b| b.omni())
        .build()
        .await?;

    println!("Server is running on {}", context.address());

    let mut listener = context.listen();
    while let Ok((stream, addr)) = listener.accept().await {
        println!("Accepted connection from {}", addr);
        tokio::spawn(async move {
            let (mut reader, mut writer) = io::split(stream);
            let _ = io::copy(&mut reader, &mut writer).await;
        });
    }

    Ok(())
}
