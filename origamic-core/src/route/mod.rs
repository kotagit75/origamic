//! Protocol-independent, bounded routing primitives.

pub mod branch;
pub mod keyed;

#[cfg(test)]
mod tests {
    use super::{
        branch::{BranchRouter, Destination, RouteError},
        keyed::{DeliveryError, KeyedRouter},
    };
    use tokio::sync::mpsc;

    // Classification deliberately lives outside both routing primitives.
    fn binary_policy(packet: &[u8]) -> Option<(u8, &[u8])> {
        let (&key, payload) = packet.split_first()?;
        Some((key, payload))
    }

    fn line_policy(line: &str) -> Option<(&str, &str)> {
        line.split_once(':')
    }

    #[tokio::test]
    async fn routes_binary_and_line_protocols_with_distinct_keys() {
        let mut binary = KeyedRouter::default();
        let (binary_tx, mut binary_rx) = mpsc::channel(1);
        assert!(binary.register(3u8, binary_tx).is_ok());
        let (key, payload) = binary_policy(b"\x03hello").unwrap();
        assert!(binary.try_deliver(&key, payload.to_vec()).is_ok());
        assert_eq!(binary_rx.recv().await.unwrap(), b"hello");

        let mut lines = KeyedRouter::default();
        let (line_tx, mut line_rx) = mpsc::channel(1);
        assert!(lines.register("alpha", line_tx).is_ok());
        let (key, payload) = line_policy("alpha:hello").unwrap();
        assert!(lines.try_deliver(&key, payload).is_ok());
        assert_eq!(line_rx.recv().await, Some("hello"));
    }

    #[tokio::test]
    async fn routes_known_and_unknown_keys_to_different_receivers() {
        let mut sessions = KeyedRouter::default();
        let (session_tx, mut session_rx) = mpsc::channel(1);
        let (new_tx, mut new_rx) = mpsc::channel(1);
        let (errors_tx, mut errors_rx) = mpsc::channel(1);
        let branches = BranchRouter::new(new_tx, errors_tx);
        assert!(sessions.register(1, session_tx).is_ok());

        assert!(sessions.try_deliver(&1, "existing").is_ok());
        match sessions.try_deliver(&2, "new") {
            Err(DeliveryError::Unknown(value)) => {
                branches.try_route(Destination::First, value).unwrap()
            }
            other => panic!("unexpected route result: {other:?}"),
        }
        match sessions.try_deliver(&1, "overloaded") {
            Err(DeliveryError::Full(value)) => {
                branches.try_route(Destination::Second, value).unwrap()
            }
            other => panic!("unexpected route result: {other:?}"),
        }
        assert_eq!(new_rx.recv().await, Some("new"));
        assert_eq!(errors_rx.recv().await, Some("overloaded"));
        assert_eq!(session_rx.recv().await, Some("existing"));

        drop(new_rx);
        assert!(matches!(
            branches.try_route(Destination::First, "closed"),
            Err(RouteError::Closed("closed"))
        ));
    }
}
