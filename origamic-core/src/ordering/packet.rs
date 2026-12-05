//! Sequenced data and control packets used by [`OrderingStream`](super::stream::OrderingStream).

use std::io;

use bytes::{Buf, BufMut, BytesMut};
use serde::{Deserialize, Serialize};
use tokio_util::codec::{Decoder, Encoder};

use crate::ProtocolError;

/// Packet exchanged by two ordering-stream sessions.
///
/// Data packets carry a sequence number and payload. Acknowledgements confirm
/// receipt, while negative acknowledgements request retransmission starting at
/// the expected sequence.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Packet {
    /// Data payload tagged with its monotonically increasing sequence number.
    Data(u64, Vec<u8>),
    /// Requests retransmission of the packet at the expected sequence number.
    Nack(u64),
    /// Confirms receipt of the packet with this sequence number.
    Ack(u64),
}

impl Packet {
    /// Creates a data packet.
    pub fn new_data(seq: u64, payload: Vec<u8>) -> Self {
        Self::Data(seq, payload)
    }

    /// Creates a negative acknowledgement for `expected_seq`.
    pub fn new_nack(expected_seq: u64) -> Self {
        Self::Nack(expected_seq)
    }

    /// Creates an acknowledgement for `confirmed_seq`.
    pub fn new_ack(confirmed_seq: u64) -> Self {
        Self::Ack(confirmed_seq)
    }

    /// Serializes this packet using Postcard.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::Serialization`] if encoding fails.
    pub fn encode(&self) -> Result<Vec<u8>, ProtocolError> {
        postcard::to_allocvec(self).map_err(|e| ProtocolError::Serialization(e.to_string()))
    }

    /// Deserializes a packet from Postcard-encoded bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::Deserialization`] if decoding fails.
    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        postcard::from_bytes(bytes).map_err(|e| ProtocolError::Deserialization(e.to_string()))
    }
}

/// Length-delimited codec for ordering packets.
///
/// Encoded packet payloads larger than 2048 bytes are rejected.
pub struct PacketCodec;

const MAX_ENCODED_PACKET_SIZE: usize = 2048;

impl Encoder<Packet> for PacketCodec {
    type Error = io::Error;

    fn encode(&mut self, item: Packet, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let encoded = item.encode().map_err(|e| {
            io::Error::new(io::ErrorKind::InvalidData, format!("Encode error: {:?}", e))
        })?;

        dst.reserve(4 + encoded.len());
        dst.put_u32(encoded.len() as u32);
        dst.put_slice(&encoded);

        Ok(())
    }
}

impl Decoder for PacketCodec {
    type Item = Packet;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() < 4 {
            return Ok(None);
        }

        let mut length_bytes = [0u8; 4];
        length_bytes.copy_from_slice(&src[..4]);
        let length = u32::from_be_bytes(length_bytes) as usize;
        if length > MAX_ENCODED_PACKET_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "ordering packet exceeds the maximum encoded size",
            ));
        }

        if src.len() < 4 + length {
            return Ok(None);
        }

        src.advance(4);

        let payload = src.split_to(length);
        match Packet::decode(&payload) {
            Ok(packet) => Ok(Some(packet)),
            Err(e) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Decode error: {:?}", e),
            )),
        }
    }
}
