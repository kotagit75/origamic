use super::*;

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::{Duration, timeout},
};

type Frame = (u32, Vec<u8>, oneshot::Sender<()>);

struct Encoder {
    key: u32,
    text: bool,
}
impl MessageEncoder for Encoder {
    type Message = Frame;
    fn data(&mut self, data: &[u8], done: oneshot::Sender<()>) -> io::Result<(Frame, usize)> {
        let mut bytes = vec![if self.text { b':' } else { 0 }];
        bytes.extend_from_slice(data);
        Ok(((self.key, bytes, done), data.len()))
    }
    fn close(&mut self, done: oneshot::Sender<()>) -> io::Result<Frame> {
        Ok((self.key, vec![if self.text { b'!' } else { 255 }], done))
    }
}

struct Policy {
    next: u32,
    text: bool,
}
impl SessionPolicy for Policy {
    type Address = u8;
    type Key = u32;
    type Encoder = Encoder;
    fn new_key(&mut self, _: &u8) -> io::Result<u32> {
        let key = self.next;
        self.next += 1;
        Ok(key)
    }
    fn encoder(&self, key: &u32) -> Encoder {
        Encoder {
            key: *key,
            text: self.text,
        }
    }
}

struct CollisionPolicy;
impl SessionPolicy for CollisionPolicy {
    type Address = u8;
    type Key = u32;
    type Encoder = Encoder;
    fn new_key(&mut self, _: &u8) -> io::Result<u32> {
        Ok(7)
    }
    fn encoder(&self, key: &u32) -> Encoder {
        Encoder {
            key: *key,
            text: false,
        }
    }
}

#[tokio::test]
async fn collision_does_not_replace_active_or_recent_session() {
    let (_input, incoming) = mpsc::channel(8);
    let (outgoing, mut messages) = mpsc::channel(8);
    let factory = SessionFactory::start(
        CollisionPolicy,
        None,
        incoming,
        outgoing,
        Arc::new(()),
        SessionLimits {
            receive: 1,
            pending_writes: 2,
            retired: 2,
            accepted: 2,
            connects: 2,
        },
    )
    .unwrap();
    let mut first = factory.connect(1).await.unwrap();
    assert_eq!(
        factory.connect(1).await.err().unwrap().kind(),
        io::ErrorKind::AlreadyExists
    );
    first.write_all(b"active").await.unwrap();
    let (_, payload, done) = messages.recv().await.unwrap();
    assert_eq!(&payload[1..], b"active");
    done.send(()).unwrap();
    first.flush().await.unwrap();
    drop(first);
    let (_, _, _) = timeout(Duration::from_secs(1), messages.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        factory.connect(1).await.err().unwrap().kind(),
        io::ErrorKind::AlreadyExists
    );
}

fn setup(
    text: bool,
) -> (
    SessionFactory<Policy>,
    mpsc::Sender<SessionEvent<u32, u8>>,
    mpsc::Receiver<Frame>,
) {
    let (in_tx, incoming) = mpsc::channel(16);
    let (outgoing, out_rx) = mpsc::channel(16);
    let factory = SessionFactory::start(
        Policy { next: 1, text },
        Some(9),
        incoming,
        outgoing,
        Arc::new(()),
        SessionLimits {
            receive: 1,
            pending_writes: 2,
            retired: 4,
            accepted: 2,
            connects: 2,
        },
    )
    .unwrap();
    (factory, in_tx, out_rx)
}

#[tokio::test]
async fn routes_two_encodings_and_concurrent_sessions() {
    for text in [false, true] {
        let (factory, input, mut output) = setup(text);
        let mut listener = factory.listen(Some(9)).await.unwrap();
        let mut local = factory.connect(7).await.unwrap();
        local.write_all(b"hello").await.unwrap();
        let (key, bytes, done) = output.recv().await.unwrap();
        assert_eq!(key, 1);
        assert_eq!(&bytes[1..], b"hello");
        done.send(()).unwrap();
        local.flush().await.unwrap();
        input
            .send(SessionEvent::Data {
                key: 1,
                peer: 7,
                data: b"reply".to_vec(),
                open: false,
            })
            .await
            .unwrap();
        input
            .send(SessionEvent::Data {
                key: 2,
                peer: 7,
                data: b"other".to_vec(),
                open: true,
            })
            .await
            .unwrap();
        let (mut remote, peer) = listener.accept().await.unwrap();
        assert_eq!(peer, Some(7));
        let mut buf = [0; 5];
        local.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"reply");
        remote.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"other");
        input.send(SessionEvent::Close(1)).await.unwrap();
        assert_eq!(local.read(&mut buf).await.unwrap(), 0);
        assert_eq!(
            local.write_all(b"closed").await.unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }
}

#[tokio::test]
async fn successful_shutdown_remains_idempotent_after_session_removal() {
    let (factory, _input, mut output) = setup(false);
    let mut stream = factory.connect(7).await.unwrap();
    let mut shutdown = Box::pin(stream.shutdown());
    assert!(matches!(futures::poll!(&mut shutdown), Poll::Pending));
    let (_, _, done) = output.recv().await.unwrap();
    done.send(()).unwrap();
    shutdown.await.unwrap();
    tokio::task::yield_now().await;
    stream.shutdown().await.unwrap();
}

#[tokio::test]
async fn overflow_fails_only_the_stalled_session() {
    let (factory, input, mut output) = setup(false);
    let mut listener = factory.listen(None).await.unwrap();
    input
        .send(SessionEvent::Data {
            key: 10,
            peer: 1,
            data: vec![1],
            open: true,
        })
        .await
        .unwrap();
    let (mut stalled, _) = listener.accept().await.unwrap();
    input
        .send(SessionEvent::Data {
            key: 10,
            peer: 1,
            data: vec![2],
            open: false,
        })
        .await
        .unwrap();
    input
        .send(SessionEvent::Data {
            key: 11,
            peer: 2,
            data: vec![3],
            open: true,
        })
        .await
        .unwrap();
    let (mut healthy, _) = listener.accept().await.unwrap();
    assert_eq!(healthy.read_u8().await.unwrap(), 3);
    assert_eq!(stalled.read_u8().await.unwrap(), 1);
    assert_eq!(
        stalled.read_u8().await.unwrap_err().kind(),
        io::ErrorKind::OutOfMemory
    );
    assert_eq!(
        stalled.write_all(b"x").await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(
        timeout(Duration::from_secs(1), output.recv())
            .await
            .unwrap()
            .unwrap()
            .0,
        10
    );
}

#[tokio::test]
async fn cancelled_connect_releases_reserved_key_and_sends_close() {
    let (factory, _input, mut output) = setup(false);
    let mut connect = Box::pin(factory.connect(7));
    assert!(matches!(futures::poll!(&mut connect), Poll::Pending));
    drop(connect);
    let (key, close, _) = timeout(Duration::from_secs(1), output.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(key, 1);
    assert_eq!(close, vec![255]);
    let mut next = factory.connect(7).await.unwrap();
    next.write_all(b"new").await.unwrap();
    assert_eq!(
        timeout(Duration::from_secs(1), output.recv())
            .await
            .unwrap()
            .unwrap()
            .0,
        2
    );
}

#[tokio::test]
async fn full_accept_queue_is_reported_without_blocking_existing_sessions() {
    let (factory, input, mut output) = setup(false);
    let mut listener = factory.listen(None).await.unwrap();
    for key in 1..=3 {
        input
            .send(SessionEvent::Data {
                key,
                peer: key as u8,
                data: vec![key as u8],
                open: true,
            })
            .await
            .unwrap();
    }
    let (key, close, _) = timeout(Duration::from_secs(1), output.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(key, 3);
    assert_eq!(close, vec![255]);
    assert_eq!(
        listener.accept().await.err().unwrap().kind(),
        io::ErrorKind::OutOfMemory
    );
    let (mut first, _) = listener.accept().await.unwrap();
    assert_eq!(first.read_u8().await.unwrap(), 1);
}

#[tokio::test]
async fn input_shutdown_fails_active_streams_and_listener() {
    let (factory, input, _output) = setup(false);
    let mut listener = factory.listen(None).await.unwrap();
    let mut stream = factory.connect(7).await.unwrap();
    drop(input);
    assert_eq!(
        timeout(Duration::from_secs(1), stream.read_u8())
            .await
            .unwrap()
            .unwrap_err()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(
        listener.accept().await.err().unwrap().kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[tokio::test]
async fn dropping_old_stream_does_not_close_reused_key() {
    let (in_tx, incoming) = mpsc::channel(16);
    let (outgoing, _out_rx) = mpsc::channel(16);
    let factory = SessionFactory::start(
        Policy {
            next: 1,
            text: false,
        },
        Some(9),
        incoming,
        outgoing,
        Arc::new(()),
        SessionLimits {
            receive: 4,
            pending_writes: 2,
            retired: 1,
            accepted: 2,
            connects: 2,
        },
    )
    .unwrap();
    let mut listener = factory.listen(None).await.unwrap();
    in_tx
        .send(SessionEvent::Data {
            key: 10,
            peer: 1,
            data: vec![1],
            open: true,
        })
        .await
        .unwrap();
    let (old, _) = listener.accept().await.unwrap();
    in_tx.send(SessionEvent::Close(10)).await.unwrap();
    in_tx.send(SessionEvent::Close(11)).await.unwrap();
    in_tx
        .send(SessionEvent::Data {
            key: 10,
            peer: 1,
            data: vec![2],
            open: true,
        })
        .await
        .unwrap();
    let (mut current, _) = listener.accept().await.unwrap();
    drop(old);
    tokio::time::sleep(Duration::from_millis(20)).await;
    in_tx
        .send(SessionEvent::Data {
            key: 10,
            peer: 1,
            data: vec![3],
            open: false,
        })
        .await
        .unwrap();
    assert_eq!(current.read_u8().await.unwrap(), 2);
    assert_eq!(
        timeout(Duration::from_secs(1), current.read_u8())
            .await
            .unwrap()
            .unwrap(),
        3
    );
}
