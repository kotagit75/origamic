//! Sequence, acknowledgement, and retransmission state for an ordered stream.

use std::collections::BTreeMap;

use crate::ordering::packet::Packet;

const SEND_WINDOW: usize = 32;
const RECEIVE_WINDOW: u64 = 64;

/// An action for forwarding data or packets between the application and network.
pub enum Action {
    /// Delivers ordered payload bytes to the upper stream.
    SendToUpper(Vec<u8>),
    /// Sends a packet over the lower network stream.
    SendToNetwork(Packet),
}

/// Mutable protocol state for one ordered stream session.
///
/// The sender keeps a bounded window of unacknowledged packets. The receiver
/// buffers a bounded range of out-of-order packets and releases data to the
/// upper stream only when all preceding sequences are available.
pub struct OrderingState {
    snd_seq: u64,
    expected_seq: u64,
    snd_buf: BTreeMap<u64, Vec<u8>>,
    recv_buf: BTreeMap<u64, Vec<u8>>,
}

impl OrderingState {
    /// Creates a new session with sequence numbers starting at zero.
    pub fn new() -> Self {
        Self {
            snd_seq: 0,
            expected_seq: 0,
            snd_buf: BTreeMap::new(),
            recv_buf: BTreeMap::new(),
        }
    }

    /// Returns whether another packet can be added to the send window.
    pub fn can_send(&self) -> bool {
        self.snd_buf.len() < SEND_WINDOW
    }

    /// Returns whether any sent packets are awaiting acknowledgement.
    pub fn has_unacknowledged(&self) -> bool {
        !self.snd_buf.is_empty()
    }

    /// Applies a packet received from the network and returns resulting actions.
    pub fn on_network_packet(&mut self, packet: Packet) -> Vec<Action> {
        let mut actions = Vec::new();

        match packet {
            Packet::Data(seq, _) if seq < self.expected_seq => {
                actions.push(Action::SendToNetwork(Packet::new_ack(seq)));
            }
            Packet::Data(seq, payload) if seq == self.expected_seq => {
                actions.push(Action::SendToUpper(payload));
                actions.push(Action::SendToNetwork(Packet::new_ack(seq)));
                self.advance_expected();
                while let Some(payload) = self.recv_buf.remove(&self.expected_seq) {
                    let seq = self.expected_seq;
                    actions.push(Action::SendToUpper(payload));
                    actions.push(Action::SendToNetwork(Packet::new_ack(seq)));
                    self.advance_expected();
                }
            }
            Packet::Data(seq, payload) => {
                if seq - self.expected_seq <= RECEIVE_WINDOW {
                    self.recv_buf.entry(seq).or_insert(payload);
                    actions.push(Action::SendToNetwork(Packet::new_nack(self.expected_seq)));
                } else {
                    actions.push(Action::SendToNetwork(Packet::new_nack(self.expected_seq)));
                }
            }
            Packet::Nack(expected_seq) => {
                if let Some(payload) = self.snd_buf.get(&expected_seq).cloned() {
                    actions.push(Action::SendToNetwork(Packet::new_data(
                        expected_seq,
                        payload,
                    )));
                }
            }
            Packet::Ack(confirmed_seq) => {
                self.snd_buf.remove(&confirmed_seq);
            }
        }

        actions
    }

    /// Assigns a sequence number to application data and returns send actions.
    ///
    /// If the send window is full, the payload is not accepted and no actions
    /// are returned.
    pub fn on_data(&mut self, payload: Vec<u8>) -> Vec<Action> {
        if !self.can_send() {
            return Vec::new();
        }

        let seq = self.snd_seq;
        self.snd_buf.insert(seq, payload.clone());
        self.snd_seq = self.snd_seq.saturating_add(1);

        vec![Action::SendToNetwork(Packet::new_data(seq, payload))]
    }

    /// Returns send actions for every packet still awaiting acknowledgement.
    pub fn retransmit_unacknowledged(&self) -> Vec<Action> {
        self.snd_buf
            .iter()
            .map(|(&seq, payload)| Action::SendToNetwork(Packet::new_data(seq, payload.clone())))
            .collect()
    }

    /// Retransmits the oldest unacknowledged packet, avoiding a full-window
    /// burst when the network is slower than the retransmission interval.
    pub fn retransmit_oldest_unacknowledged(&self) -> Vec<Action> {
        self.snd_buf
            .first_key_value()
            .map(|(&seq, payload)| {
                vec![Action::SendToNetwork(Packet::new_data(
                    seq,
                    payload.clone(),
                ))]
            })
            .unwrap_or_default()
    }

    fn advance_expected(&mut self) {
        self.expected_seq = self.expected_seq.saturating_add(1);
    }
}

impl Default for OrderingState {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packets(actions: Vec<Action>) -> Vec<Packet> {
        actions
            .into_iter()
            .filter_map(|action| match action {
                Action::SendToNetwork(packet) => Some(packet),
                Action::SendToUpper(_) => None,
            })
            .collect()
    }

    fn delivered(actions: Vec<Action>) -> Vec<Vec<u8>> {
        actions
            .into_iter()
            .filter_map(|action| match action {
                Action::SendToUpper(payload) => Some(payload),
                Action::SendToNetwork(_) => None,
            })
            .collect()
    }

    #[test]
    fn holds_out_of_order_data_until_missing_sequence_arrives() {
        let mut state = OrderingState::new();

        let actions = state.on_network_packet(Packet::new_data(1, b"second".to_vec()));
        assert!(
            delivered(
                actions
                    .iter()
                    .map(|action| match action {
                        Action::SendToUpper(data) => Action::SendToUpper(data.clone()),
                        Action::SendToNetwork(packet) => Action::SendToNetwork(packet.clone()),
                    })
                    .collect()
            )
            .is_empty()
        );
        assert!(matches!(packets(actions).as_slice(), [Packet::Nack(0)]));

        let actions = state.on_network_packet(Packet::new_data(0, b"first".to_vec()));
        assert_eq!(
            delivered(
                actions
                    .iter()
                    .map(|action| match action {
                        Action::SendToUpper(data) => Action::SendToUpper(data.clone()),
                        Action::SendToNetwork(packet) => Action::SendToNetwork(packet.clone()),
                    })
                    .collect()
            ),
            [b"first".to_vec(), b"second".to_vec()]
        );
        assert!(matches!(
            packets(actions).as_slice(),
            [Packet::Ack(0), Packet::Ack(1)]
        ));
    }

    #[test]
    fn duplicate_data_is_not_delivered_twice_and_is_acknowledged() {
        let mut state = OrderingState::new();
        state.on_network_packet(Packet::new_data(0, b"once".to_vec()));

        let actions = state.on_network_packet(Packet::new_data(0, b"once".to_vec()));
        assert!(
            delivered(
                actions
                    .iter()
                    .map(|action| match action {
                        Action::SendToUpper(data) => Action::SendToUpper(data.clone()),
                        Action::SendToNetwork(packet) => Action::SendToNetwork(packet.clone()),
                    })
                    .collect()
            )
            .is_empty()
        );
        assert!(matches!(packets(actions).as_slice(), [Packet::Ack(0)]));
    }

    #[test]
    fn paced_retransmission_advances_after_oldest_ack() {
        let mut state = OrderingState::new();
        state.on_data(b"first".to_vec());
        state.on_data(b"second".to_vec());
        assert!(matches!(
            packets(state.retransmit_oldest_unacknowledged()).as_slice(),
            [Packet::Data(0, data)] if data == b"first"
        ));
        state.on_network_packet(Packet::Ack(0));
        assert!(matches!(
            packets(state.retransmit_oldest_unacknowledged()).as_slice(),
            [Packet::Data(1, data)] if data == b"second"
        ));
        state.on_network_packet(Packet::Ack(1));
        assert!(state.retransmit_oldest_unacknowledged().is_empty());
    }

    #[test]
    fn retransmits_unacknowledged_data_and_bounds_the_send_window() {
        let mut state = OrderingState::new();
        for _ in 0..32 {
            state.on_data(vec![1]);
        }
        assert!(!state.can_send());
        assert_eq!(state.retransmit_unacknowledged().len(), 32);

        state.on_network_packet(Packet::Ack(0));
        assert!(state.can_send());
    }
}
