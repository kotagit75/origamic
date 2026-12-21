//! Maps gossip stream payloads to session addresses `(sender, stream_id)`.

use std::io;

use crate::{
    layer::address::AddressMap,
    overlay::{address::OverlayAddress, session_codec::decode_stream_payload},
};

/// Longest payload peeked when deriving an address from a message.
pub(crate) const PEEK: usize = 8192;

pub(crate) struct FrameAddress;

impl AddressMap<OverlayAddress, (OverlayAddress, u64)> for FrameAddress {
    fn inbound(
        &self,
        sender: Option<&OverlayAddress>,
        head: &[u8],
    ) -> Option<(OverlayAddress, u64)> {
        // Application payloads and malformed frames yield no address and are dropped.
        Some((*sender?, decode_stream_payload(head)?.stream_id))
    }

    fn outbound(&self, upper: &(OverlayAddress, u64)) -> io::Result<OverlayAddress> {
        Ok(upper.0)
    }
}
