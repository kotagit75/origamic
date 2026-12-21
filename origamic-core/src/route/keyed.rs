//! Single-owner routing table for keyed messages.
//!
//! The caller owns classification and session lifecycle. This module has no
//! knowledge of wire formats, addresses, or how a key is assigned.

use std::{collections::HashMap, hash::Hash};

use tokio::sync::mpsc;

/// Failure to deliver an item. Every variant preserves the undelivered value.
#[derive(Debug)]
pub enum DeliveryError<T> {
    /// There is no registered receiver for this key.
    Unknown(T),
    /// The receiver exists but its bounded queue is full.
    Full(T),
    /// The receiver has been dropped and the route was removed.
    Closed(T),
}

/// Bounded per-key destinations, managed by a single owner.
///
/// `try_deliver` never waits on a slow consumer. Callers must decide how to
/// handle overload; in particular, they must not treat a rejected item as sent.
pub struct KeyedRouter<K, T> {
    destinations: HashMap<K, mpsc::Sender<T>>,
}

impl<K, T> Default for KeyedRouter<K, T> {
    fn default() -> Self {
        Self {
            destinations: HashMap::new(),
        }
    }
}

impl<K: Eq + Hash, T> KeyedRouter<K, T> {
    /// Registers a destination if the key is not already in use.
    ///
    /// Returns the supplied sender on collision without replacing the existing
    /// destination. The caller chooses the receiver's capacity and lifetime.
    pub fn register(&mut self, key: K, sender: mpsc::Sender<T>) -> Result<(), mpsc::Sender<T>> {
        match self.destinations.entry(key) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(sender);
                Ok(())
            }
            std::collections::hash_map::Entry::Occupied(_) => Err(sender),
        }
    }

    /// Returns whether a destination is currently registered.
    pub fn contains(&self, key: &K) -> bool {
        self.destinations.contains_key(key)
    }

    /// Removes a destination and returns its sender, if registered.
    pub fn remove(&mut self, key: &K) -> Option<mpsc::Sender<T>> {
        self.destinations.remove(key)
    }

    /// Routes an item without blocking other destinations.
    pub fn try_deliver(&mut self, key: &K, item: T) -> Result<(), DeliveryError<T>> {
        let Some(sender) = self.destinations.get(key) else {
            return Err(DeliveryError::Unknown(item));
        };
        match sender.try_send(item) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(item)) => Err(DeliveryError::Full(item)),
            Err(mpsc::error::TrySendError::Closed(item)) => {
                self.destinations.remove(key);
                Err(DeliveryError::Closed(item))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn routes_distinct_message_types_and_preserves_failed_items() {
        let mut routes = KeyedRouter::default();
        let (first_tx, mut first_rx) = mpsc::channel(1);
        let (second_tx, mut second_rx) = mpsc::channel(1);
        assert!(routes.register(("node", 1u64), first_tx).is_ok());
        assert!(routes.register(("node", 2u64), second_tx).is_ok());
        let (duplicate, _) = mpsc::channel(1);
        assert!(routes.register(("node", 1), duplicate).is_err());
        assert!(routes.try_deliver(&("node", 1), vec![1]).is_ok());
        assert!(matches!(
            routes.try_deliver(&("node", 1), vec![2]),
            Err(DeliveryError::Full(value)) if value == vec![2]
        ));
        assert!(routes.try_deliver(&("node", 2), vec![3]).is_ok());
        assert_eq!(second_rx.recv().await, Some(vec![3]));
        assert_eq!(first_rx.recv().await, Some(vec![1]));
        drop(first_rx);
        assert!(matches!(
            routes.try_deliver(&("node", 1), vec![4]),
            Err(DeliveryError::Closed(value)) if value == vec![4]
        ));
        assert!(matches!(
            routes.try_deliver(&("node", 1), vec![5]),
            Err(DeliveryError::Unknown(value)) if value == vec![5]
        ));

        let mut text_routes = KeyedRouter::default();
        let (tx, mut rx) = mpsc::channel(1);
        assert!(text_routes.register(7u8, tx).is_ok());
        assert!(text_routes.try_deliver(&7, String::from("line")).is_ok());
        assert_eq!(rx.recv().await.as_deref(), Some("line"));
    }
}
