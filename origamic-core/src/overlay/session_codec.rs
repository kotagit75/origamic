//! Overlay-specific mapping between signed gossip metadata and stream frames.

use serde::{Deserialize, Serialize};
use std::io;
use tokio::sync::oneshot;

#[cfg(test)]
use crate::overlay::message::GossipMessage;

use crate::{
    gossip::node::OutgoingLocalMessage,
    overlay::{address::OverlayAddress, message::StreamFrame},
    session::message::MessageEncoder,
};

pub(crate) type SessionKey = (OverlayAddress, u64);

const MAX_FRAME_PAYLOAD: usize = 4096;

/// Payload type used by the session-based overlay. The tag is inside the
/// signed gossip payload, so application bytes cannot masquerade as frames.
#[derive(Serialize, Deserialize)]
pub(crate) enum Payload {
    Stream(Vec<u8>),
    Application(Vec<u8>),
}

pub(crate) fn application_payload(bytes: Vec<u8>) -> io::Result<Vec<u8>> {
    postcard::to_allocvec(&Payload::Application(bytes))
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// Stream encoder using explicitly tagged payloads.
pub struct TaggedOverlayEncoder {
    key: SessionKey,
    first: bool,
}

impl TaggedOverlayEncoder {
    pub(crate) fn new(key: SessionKey) -> Self {
        Self { key, first: true }
    }

    fn tag(mut message: OutgoingLocalMessage) -> io::Result<OutgoingLocalMessage> {
        message.payload = postcard::to_allocvec(&Payload::Stream(message.payload))
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        Ok(message)
    }
}

impl MessageEncoder for TaggedOverlayEncoder {
    type Message = OutgoingLocalMessage;

    fn data(
        &mut self,
        data: &[u8],
        done: oneshot::Sender<()>,
    ) -> io::Result<(Self::Message, usize)> {
        let count = data.len().min(MAX_FRAME_PAYLOAD);
        let frame = if self.first {
            StreamFrame::new_init(self.key.1, data[..count].to_vec())
        } else {
            StreamFrame::new_data(self.key.1, data[..count].to_vec())
        };
        let payload = frame
            .encode()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        self.first = false;
        Ok((
            Self::tag(OutgoingLocalMessage::to_with_done(
                self.key.0, payload, done,
            ))?,
            count,
        ))
    }

    fn close(&mut self, done: oneshot::Sender<()>) -> io::Result<Self::Message> {
        let payload = StreamFrame::new_close(self.key.1)
            .encode()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        Self::tag(OutgoingLocalMessage::to_with_done(
            self.key.0, payload, done,
        ))
    }
}

#[cfg(test)]
/// Caller must supply a gossip message already authenticated by the service.
pub(crate) fn tagged_inbound(
    local: OverlayAddress,
    message: GossipMessage,
) -> Option<(SessionKey, StreamFrame)> {
    if message.recipient.is_some_and(|target| target != local) {
        return None;
    }

    let frame = decode_stream_payload(&message.payload)?;
    Some(((message.sender, frame.stream_id), frame))
}

/// Decodes a tagged payload; application payloads are rejected.
pub(crate) fn decode_stream_payload(payload: &[u8]) -> Option<StreamFrame> {
    let Payload::Stream(frame) = postcard::from_bytes(payload).ok()? else {
        return None;
    };
    StreamFrame::decode(&frame).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::overlay::address::Keypair;
    use uuid::Uuid;

    #[test]
    fn encoder_preserves_session_identity_and_filters_recipient() {
        let local = Keypair::generate().address;
        let remote = Keypair::generate().address;
        let other = Keypair::generate().address;
        let mut encoder = TaggedOverlayEncoder::new((remote, 17));
        let (done, _) = oneshot::channel();
        let (init, count) = encoder.data(b"hello", done).unwrap();
        assert_eq!(count, 5);
        assert_eq!(init.recipient, Some(remote));
        let Payload::Stream(encoded) = postcard::from_bytes(&init.payload).unwrap() else {
            panic!("expected stream payload");
        };
        let frame = StreamFrame::decode(&encoded).unwrap();
        assert!(frame.is_init);
        assert_eq!(frame.stream_id, 17);
        assert_eq!(frame.data, b"hello");
        let (done, _) = oneshot::channel();
        let (next, _) = encoder.data(b"next", done).unwrap();
        let Payload::Stream(encoded) = postcard::from_bytes(&next.payload).unwrap() else {
            panic!("expected stream payload");
        };
        assert!(!StreamFrame::decode(&encoded).unwrap().is_init);
        let message = GossipMessage {
            network_id: Uuid::nil(),
            id: Uuid::new_v4(),
            sender: remote,
            recipient: Some(local),
            payload: next.payload,
            ttl: 7,
            signature: vec![],
            is_control: false,
        };
        assert_eq!(
            tagged_inbound(local, message.clone()).unwrap().0,
            (remote, 17)
        );
        assert!(tagged_inbound(other, message).is_none());
    }

    #[test]
    fn tagged_application_bytes_cannot_become_stream_frames() {
        let sender = Keypair::generate().address;
        let recipient = Keypair::generate().address;
        let frame = StreamFrame::new_init(7, b"data".to_vec()).encode().unwrap();
        let mut message = GossipMessage {
            network_id: Uuid::nil(),
            id: Uuid::new_v4(),
            sender,
            recipient: Some(recipient),
            payload: application_payload(frame.clone()).unwrap(),
            ttl: 7,
            signature: vec![],
            is_control: false,
        };
        assert!(tagged_inbound(recipient, message.clone()).is_none());
        message.payload = postcard::to_allocvec(&Payload::Stream(frame)).unwrap();
        assert_eq!(tagged_inbound(recipient, message).unwrap().0, (sender, 7));
    }
}
