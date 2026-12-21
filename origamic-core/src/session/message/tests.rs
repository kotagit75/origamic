use super::*;

use tokio::io::AsyncWriteExt;

struct Message {
    bytes: Vec<u8>,
    done: oneshot::Sender<()>,
}

struct Binary;
impl MessageEncoder for Binary {
    type Message = Message;

    fn data(&mut self, data: &[u8], done: oneshot::Sender<()>) -> io::Result<(Message, usize)> {
        let count = data.len().min(2);
        let mut bytes = vec![count as u8];
        bytes.extend_from_slice(&data[..count]);
        Ok((Message { bytes, done }, count))
    }

    fn close(&mut self, done: oneshot::Sender<()>) -> io::Result<Message> {
        Ok(Message {
            bytes: vec![0],
            done,
        })
    }
}

struct Text;
impl MessageEncoder for Text {
    type Message = Message;

    fn data(&mut self, data: &[u8], done: oneshot::Sender<()>) -> io::Result<(Message, usize)> {
        let mut bytes = data.to_vec();
        bytes.push(b'\n');
        Ok((Message { bytes, done }, data.len()))
    }

    fn close(&mut self, done: oneshot::Sender<()>) -> io::Result<Message> {
        Ok(Message {
            bytes: b"END\n".to_vec(),
            done,
        })
    }
}

#[tokio::test]
async fn binary_codec_respects_capacity_and_ordered_completions() {
    let (tx, mut rx) = mpsc::channel(2);
    let mut writer = MessageWriter::new(Binary, tx, 2).unwrap();
    assert_eq!(writer.write(b"abc").await.unwrap(), 2);
    assert_eq!(writer.write(b"c").await.unwrap(), 1);
    let first = rx.recv().await.unwrap();
    let second = rx.recv().await.unwrap();
    assert_eq!(first.bytes, b"\x02ab");
    assert_eq!(second.bytes, b"\x01c");
    let mut next = Box::pin(writer.write(b"d"));
    assert!(matches!(futures::poll!(&mut next), Poll::Pending));
    second.done.send(()).unwrap();
    assert!(matches!(futures::poll!(&mut next), Poll::Pending));
    first.done.send(()).unwrap();
    assert_eq!(next.await.unwrap(), 1);
    rx.recv().await.unwrap().done.send(()).unwrap();
    let mut shutdown = Box::pin(writer.shutdown());
    assert!(matches!(futures::poll!(&mut shutdown), Poll::Pending));
    let close = rx.recv().await.unwrap();
    assert_eq!(close.bytes, [0]);
    close.done.send(()).unwrap();
    shutdown.await.unwrap();
    assert_eq!(
        writer.write(b"x").await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[tokio::test]
async fn text_codec_reports_rejection_on_flush() {
    let (tx, mut rx) = mpsc::channel(1);
    let mut writer = MessageWriter::new(Text, tx, 4).unwrap();
    writer.write_all(b"hello").await.unwrap();
    let msg = rx.recv().await.unwrap();
    assert_eq!(msg.bytes, b"hello\n");
    drop(msg);
    assert_eq!(
        writer.flush().await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(
        writer.shutdown().await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[tokio::test]
async fn shutdown_cannot_be_followed_by_write_when_close_is_pending() {
    let (tx, mut rx) = mpsc::channel(1);
    let mut writer = MessageWriter::new(Text, tx, 1).unwrap();
    let mut shutdown = Box::pin(writer.shutdown());
    assert!(matches!(futures::poll!(&mut shutdown), Poll::Pending));
    drop(shutdown);
    let message = rx.recv().await.unwrap();
    assert_eq!(message.bytes, b"END\n");
    assert_eq!(
        writer.write(b"late").await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    message.done.send(()).unwrap();
    writer.shutdown().await.unwrap();
}
