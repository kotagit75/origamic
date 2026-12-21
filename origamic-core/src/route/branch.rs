//! Nonblocking delivery to one of two bounded destinations.

use tokio::sync::mpsc;

/// Destination selected by the caller's classification policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Destination {
    /// First receiver.
    First,
    /// Second receiver.
    Second,
}

/// Routing failure containing the undelivered item.
#[derive(Debug)]
pub enum RouteError<T> {
    /// The chosen destination is at capacity.
    Full(T),
    /// The chosen destination is closed.
    Closed(T),
}

/// Routes owned items to two independent, bounded queues.
///
/// The caller classifies each item and decides what to do on full or closed
/// queues. Routing is nonblocking, so one destination cannot stall the other.
pub struct BranchRouter<T> {
    first: mpsc::Sender<T>,
    second: mpsc::Sender<T>,
}

impl<T> BranchRouter<T> {
    /// Wraps two independently configured destinations.
    pub fn new(first: mpsc::Sender<T>, second: mpsc::Sender<T>) -> Self {
        Self { first, second }
    }

    /// Attempts to send `item` to the chosen destination.
    pub fn try_route(&self, destination: Destination, item: T) -> Result<(), RouteError<T>> {
        let sender = match destination {
            Destination::First => &self.first,
            Destination::Second => &self.second,
        };
        sender.try_send(item).map_err(|error| match error {
            mpsc::error::TrySendError::Full(item) => RouteError::Full(item),
            mpsc::error::TrySendError::Closed(item) => RouteError::Closed(item),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn applies_caller_policy_without_blocking_the_other_branch() {
        let (first_tx, mut first_rx) = mpsc::channel(1);
        let (second_tx, mut second_rx) = mpsc::channel(1);
        let router = BranchRouter::new(first_tx, second_tx);
        let policy = |value: u8| {
            if value.is_multiple_of(2) {
                Destination::First
            } else {
                Destination::Second
            }
        };
        router.try_route(policy(2), 2).unwrap();
        assert!(matches!(
            router.try_route(policy(4), 4),
            Err(RouteError::Full(4))
        ));
        router.try_route(policy(3), 3).unwrap();
        assert_eq!(second_rx.recv().await, Some(3));
        assert_eq!(first_rx.recv().await, Some(2));
        drop(first_rx);
        assert!(matches!(
            router.try_route(policy(6), 6),
            Err(RouteError::Closed(6))
        ));
    }
}
