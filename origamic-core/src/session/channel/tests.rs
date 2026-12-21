use super::*;

use tokio::io::AsyncReadExt;

#[tokio::test]
async fn preserves_chunk_order_and_reports_error_after_buffered_bytes() {
    let (tx, rx) = mpsc::channel(3);
    let (error_tx, error_rx) = oneshot::channel();
    tx.send(b"length:".to_vec()).await.unwrap();
    tx.send(Vec::new()).await.unwrap();
    tx.send(b"line\n".to_vec()).await.unwrap();
    drop(tx);
    error_tx.send(io::Error::other("failed")).unwrap();
    let mut reader = ChannelReader::new(rx, error_rx);
    let mut data = [0; 12];
    reader.read_exact(&mut data).await.unwrap();
    assert_eq!(&data, b"length:line\n");
    assert_eq!(
        reader.read(&mut [0]).await.unwrap_err().to_string(),
        "failed"
    );
    assert_eq!(reader.read(&mut [0]).await.unwrap(), 0);
}

#[tokio::test]
async fn reads_normal_eof_after_sender_closes() {
    let (tx, rx) = mpsc::channel(1);
    let (error_tx, error_rx) = oneshot::channel();
    drop(error_tx);
    tx.send(vec![1, 2, 3]).await.unwrap();
    drop(tx);
    let mut reader = ChannelReader::new(rx, error_rx);
    let mut data = Vec::new();
    reader.read_to_end(&mut data).await.unwrap();
    assert_eq!(data, [1, 2, 3]);
}
