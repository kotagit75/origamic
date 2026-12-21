//! Message-oriented gossip service built on a lower transport factory.

use std::{io, sync::Arc};

use tokio::{sync::mpsc, task::JoinHandle};
use uuid::Uuid;

use crate::{
    discovery::PeerDiscovery,
    factory::{Factory, Listener},
    gossip::{
        node::{GossipNode, GossipNodeHandle, OutgoingLocalMessage, process_inbound_stream},
        peers::PeerStore,
    },
    overlay::{
        address::{Keypair, OverlayAddress},
        message::GossipMessage,
    },
};

/// Message interface and peer stores for a running gossip node.
///
/// The service binds the lower listener before starting the gossip node. Its
/// incoming message receiver has a single owner; callers may route these
/// messages to protocol-specific consumers. Fanout uses bounded per-peer
/// queues and never waits for a full peer queue. A full or closed queue causes
/// that peer's message to be rejected, while other peers may still receive it.
/// For messages carrying a `done_tx`, it is signalled when at least one peer
/// queue accepted the message and closed when all rejected it;
/// messages without one report the rejection through logging. Relay remains
/// best-effort, and queue acceptance does not confirm remote delivery. When
/// the incoming queue is full, local delivery is logged and dropped so relay
/// can continue.
pub struct GossipService<F: Factory> {
    /// Messages originating from the local node.
    pub outgoing: mpsc::Sender<OutgoingLocalMessage>,
    /// Authenticated messages for this network.
    incoming: Option<mpsc::Receiver<GossipMessage>>,
    /// Known lower transport addresses.
    pub lower_peers: PeerStore<F::Address>,
    /// Authenticated overlay identities observed by the gossip node.
    pub overlay_peers: PeerStore<OverlayAddress>,
    tasks: Vec<JoinHandle<()>>,
}

impl<F: Factory> GossipService<F> {
    /// Starts the lower listener, gossip node, and optional discovery feed.
    pub async fn start(
        network_id: Uuid,
        keypair: Keypair,
        lower: Arc<F>,
        initial_peers: Vec<F::Address>,
        discovery: Option<Arc<dyn PeerDiscovery<Address = F::Address>>>,
    ) -> io::Result<Self> {
        let address = lower.address();
        let discovery = discovery.map(|source| {
            let updates = source.subscribe_peers();
            (source, updates)
        });
        let mut listener = lower.listen(address.clone()).await?;
        let GossipNodeHandle {
            local_tx,
            upper_rx,
            peer_tx,
            peer_store,
            overlay_peer_store,
            task: node_task,
            ..
        } = GossipNode::spawn(network_id, keypair, lower, initial_peers, address, 7, 256);

        let listener_peers = peer_store.clone();
        let node_abort = node_task.abort_handle();
        let listener_task = tokio::spawn(async move {
            let mut workers = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => match accepted {
                        Ok((stream, address)) => {
                            if let Some(address) = address {
                                listener_peers.add_peer(address);
                            }
                            let sender = peer_tx.clone();
                            workers.spawn(async move {
                                if let Err(error) = process_inbound_stream(stream, sender).await {
                                    tracing::warn!(%error, "gossip inbound stream failed");
                                }
                            });
                        }
                        Err(error) => {
                            tracing::error!(%error, "gossip listener failed");
                            node_abort.abort();
                            break;
                        }
                    },
                    result = workers.join_next(), if !workers.is_empty() => {
                        if let Some(Err(error)) = result {
                            tracing::error!(%error, "gossip inbound task failed");
                        }
                    }
                }
            }
        });
        let mut tasks = vec![listener_task, node_task];
        if let Some((source, mut updates)) = discovery {
            peer_store.add_peers(source.known_peers());
            let peers = peer_store.clone();
            tasks.push(tokio::spawn(async move {
                loop {
                    match updates.recv().await {
                        Ok(peer) => {
                            peers.add_peer(peer);
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            peers.add_peers(source.known_peers());
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
            }));
        }

        Ok(Self {
            outgoing: local_tx,
            incoming: Some(upper_rx),
            lower_peers: peer_store,
            overlay_peers: overlay_peer_store,
            tasks,
        })
    }

    /// Takes the node's single incoming message receiver.
    pub fn take_incoming(&mut self) -> Option<mpsc::Receiver<GossipMessage>> {
        self.incoming.take()
    }
}

impl<F: Factory> Drop for GossipService<F> {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}
