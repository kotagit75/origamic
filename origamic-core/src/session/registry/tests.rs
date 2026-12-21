use super::*;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct TestEncoder {
    prefix: u8,
}

impl MessageEncoder for TestEncoder {
    type Message = (Vec<u8>, oneshot::Sender<()>);

    fn data(
        &mut self,
        data: &[u8],
        done: oneshot::Sender<()>,
    ) -> io::Result<(Self::Message, usize)> {
        let mut frame = vec![self.prefix];
        frame.extend_from_slice(data);
        Ok(((frame, done), data.len()))
    }

    fn close(&mut self, done: oneshot::Sender<()>) -> io::Result<Self::Message> {
        Ok((vec![self.prefix], done))
    }
}

#[tokio::test]
async fn factory_constructs_independent_sessions_with_caller_codecs() {
    let (tx, mut outgoing) = mpsc::channel(4);
    let mut factory = KeyedSessionFactory::new(tx, 1, 2, 8).unwrap();
    let first = factory
        .create(("user", 1), TestEncoder { prefix: b'A' })
        .unwrap();
    let second = factory
        .create(("user", 2), TestEncoder { prefix: b'B' })
        .unwrap();
    let mut first = first.into_stream();
    let mut second = second.into_stream();
    assert!(
        factory
            .create(("user", 1), TestEncoder { prefix: b'X' })
            .is_err()
    );
    first.write_all(b"one").await.unwrap();
    second.write_all(b"two").await.unwrap();
    let (one, ack_one) = outgoing.recv().await.unwrap();
    let (two, ack_two) = outgoing.recv().await.unwrap();
    assert_eq!(one, b"Aone");
    assert_eq!(two, b"Btwo");
    ack_one.send(()).unwrap();
    ack_two.send(()).unwrap();
    first.flush().await.unwrap();
    second.flush().await.unwrap();
    factory
        .table_mut()
        .deliver(&("user", 2), b"response".to_vec())
        .unwrap();
    let mut result = [0; 8];
    second.read_exact(&mut result).await.unwrap();
    assert_eq!(&result, b"response");
    factory.table_mut().close(("user", 1));
    assert_eq!(first.read(&mut [0]).await.unwrap(), 0);
}

#[tokio::test]
async fn bounded_sessions_isolate_failure_and_retain_closed_keys() {
    let mut table = SessionTable::new(2);
    let (mut stalled, _) = table.register(("peer", 1u32), 1).unwrap();
    let (mut healthy, _) = table.register(("peer", 2), 1).unwrap();
    assert!(table.register(("peer", 1), 1).is_err());
    table.deliver(&("peer", 1), vec![1]).unwrap();
    assert!(
        matches!(table.deliver(&("peer", 1), vec![2]), Err(DeliveryError::Full(data)) if data == vec![2])
    );
    table.fail(("peer", 1), io::Error::other("full"));
    table.deliver(&("peer", 2), vec![3]).unwrap();
    let mut buf = [0];
    stalled.read_exact(&mut buf).await.unwrap();
    assert_eq!(buf, [1]);
    assert_eq!(
        stalled.read(&mut buf).await.unwrap_err().to_string(),
        "full"
    );
    healthy.read_exact(&mut buf).await.unwrap();
    assert_eq!(buf, [3]);
    assert!(table.register(("peer", 1), 1).is_err());
    table.close(("peer", 2));
    table.close(("peer", 3));
    assert!(!table.is_retired(&("peer", 1)));
    assert!(table.register(("peer", 1), 1).is_ok());
}

#[tokio::test]
async fn fail_all_wakes_readers_and_prevents_false_eof() {
    let mut table = SessionTable::new(0);
    let (mut first, _) = table.register(String::from("first"), 2).unwrap();
    let (mut second, _) = table.register(String::from("second"), 2).unwrap();
    table.fail_all(io::ErrorKind::BrokenPipe, "router stopped");
    assert_eq!(
        first.read(&mut [0]).await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(
        second.read(&mut [0]).await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    assert!(!table.is_retired(&String::from("first")));
}

#[tokio::test]
async fn dropping_table_fails_active_readers() {
    let mut table = SessionTable::new(1);
    let (mut reader, _) = table.register(7, 1).unwrap();
    drop(table);
    assert_eq!(
        reader.read(&mut [0]).await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}
