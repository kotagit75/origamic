//! Message boundaries over a bidirectional carrier using a caller-supplied codec.

use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::{Decoder, Encoder, Framed};

/// Adapts a byte-stream carrier to framed input and output.
///
/// The codec specifies both directions, including its own maximum frame size
/// and malformed/truncated-input behavior. `send` flushes the frame to the
/// carrier; it does not confirm delivery to the remote application.
pub struct FramedMessages<S, C> {
    inner: Framed<S, C>,
}

impl<S, C> FramedMessages<S, C>
where
    S: AsyncRead + AsyncWrite + Unpin,
    C: Decoder + Unpin,
{
    /// Wraps a carrier and its protocol-independent codec.
    pub fn new(stream: S, codec: C) -> Self {
        Self {
            inner: Framed::new(stream, codec),
        }
    }

    /// Receives the next decoded message, or `None` at clean EOF.
    pub async fn receive(&mut self) -> Option<Result<C::Item, C::Error>> {
        self.inner.next().await
    }

    /// Encodes and flushes one message.
    pub async fn send<M>(&mut self, message: M) -> Result<(), <C as Decoder>::Error>
    where
        C: Encoder<M, Error = <C as Decoder>::Error>,
    {
        self.inner.send(message).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use tokio::io::{AsyncWriteExt, duplex};
    use tokio_util::codec::{LengthDelimitedCodec, LinesCodec};

    #[tokio::test]
    async fn length_and_line_codecs_preserve_boundaries() {
        let (left, right) = duplex(128);
        let mut sender = FramedMessages::new(left, LengthDelimitedCodec::new());
        let mut receiver = FramedMessages::new(right, LengthDelimitedCodec::new());
        sender.send(Bytes::from_static(b"first")).await.unwrap();
        sender.send(Bytes::from_static(b"second")).await.unwrap();
        assert_eq!(&receiver.receive().await.unwrap().unwrap()[..], b"first");
        assert_eq!(&receiver.receive().await.unwrap().unwrap()[..], b"second");

        let (left, right) = duplex(128);
        let mut sender = FramedMessages::new(left, LinesCodec::new_with_max_length(16));
        let mut receiver = FramedMessages::new(right, LinesCodec::new_with_max_length(16));
        sender.send("first").await.unwrap();
        sender.send("second").await.unwrap();
        assert_eq!(receiver.receive().await.unwrap().unwrap(), "first");
        assert_eq!(receiver.receive().await.unwrap().unwrap(), "second");
    }

    #[tokio::test]
    async fn fragmented_and_truncated_frames_are_handled() {
        let (mut writer, reader) = duplex(64);
        let mut receiver = FramedMessages::new(reader, LengthDelimitedCodec::new());
        writer.write_all(&[0, 0]).await.unwrap();
        writer.write_all(&[0, 3, b'a', b'b', b'c']).await.unwrap();
        assert_eq!(&receiver.receive().await.unwrap().unwrap()[..], b"abc");
        writer.write_all(&[0, 0, 0, 3, b'a']).await.unwrap();
        writer.shutdown().await.unwrap();
        assert!(receiver.receive().await.unwrap().is_err());
    }

    #[tokio::test]
    async fn oversized_frame_returns_error() {
        let (mut writer, reader) = duplex(64);
        let codec = LengthDelimitedCodec::builder()
            .max_frame_length(2)
            .new_codec();
        let mut receiver = FramedMessages::new(reader, codec);
        writer.write_all(&[0, 0, 0, 3]).await.unwrap();
        assert!(receiver.receive().await.unwrap().is_err());
    }
}
