//! Lower-layer listener adapter that performs Noise responder handshakes.

use std::{future::Future, io, pin::Pin, sync::Arc};

use origamic_core::factory::{Factory, Listener as FactoryListener};
use tokio::sync::{Semaphore, mpsc};

use crate::{
    factory::{NoiseConfig, perform_responder_handshake},
    stream::NoiseStream,
};

/// Listener that performs the responder side of a Noise handshake for every
/// accepted lower-layer connection, with up to 32 handshakes in progress.
///
/// The application receives a [`NoiseStream`] only after the handshake
/// completes and the configured remote-key verifier accepts the peer.
/// Connections with failed handshakes are discarded without stopping the
/// listener from accepting other connections.
pub struct NoiseListener<F: Factory> {
    accepted_rx: mpsc::Receiver<io::Result<(NoiseStream<F::Stream>, Option<F::Address>)>>,
}

impl<F: Factory> NoiseListener<F> {
    const MAX_CONCURRENT_HANDSHAKES: usize = 32;

    pub(crate) fn new(mut inner: F::Listener, config: NoiseConfig) -> Self {
        let (accepted_tx, accepted_rx) = mpsc::channel(Self::MAX_CONCURRENT_HANDSHAKES);
        let handshakes = Arc::new(Semaphore::new(Self::MAX_CONCURRENT_HANDSHAKES));

        tokio::spawn(async move {
            loop {
                let permit = tokio::select! {
                    _ = accepted_tx.closed() => break,
                    permit = Arc::clone(&handshakes).acquire_owned() => {
                        let Ok(permit) = permit else {
                            break;
                        };
                        permit
                    }
                };

                let accepted = tokio::select! {
                    _ = accepted_tx.closed() => break,
                    accepted = inner.accept() => accepted,
                };

                let (lower, address) = match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        let _ = accepted_tx.send(Err(error)).await;
                        break;
                    }
                };
                let accepted_tx = accepted_tx.clone();
                let config = config.clone();

                tokio::spawn(async move {
                    if let Ok(stream) = perform_responder_handshake(lower, &config).await {
                        let _ = accepted_tx.send(Ok((stream, address))).await;
                    }
                    drop(permit);
                });
            }
        });

        Self { accepted_rx }
    }
}

impl<F: Factory> FactoryListener for NoiseListener<F> {
    type Stream = NoiseStream<F::Stream>;
    type Address = F::Address;

    fn accept(
        &mut self,
    ) -> Pin<
        Box<
            dyn Future<Output = std::io::Result<(Self::Stream, Option<Self::Address>)>> + Send + '_,
        >,
    > {
        Box::pin(async move {
            self.accepted_rx.recv().await.unwrap_or_else(|| {
                Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "Noise listener has stopped",
                ))
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{factory::NoiseIdentity, stream::NoiseStreamExt};
    use origamic_core::factory::Factory;
    use tokio::{
        io::DuplexStream,
        sync::mpsc,
        time::{Duration, timeout},
    };

    struct TestListener {
        incoming_rx: mpsc::Receiver<(DuplexStream, Option<u8>)>,
    }

    impl FactoryListener for TestListener {
        type Stream = DuplexStream;
        type Address = u8;

        fn accept(
            &mut self,
        ) -> Pin<
            Box<dyn Future<Output = io::Result<(Self::Stream, Option<Self::Address>)>> + Send + '_>,
        > {
            Box::pin(async move {
                self.incoming_rx.recv().await.ok_or_else(|| {
                    io::Error::new(io::ErrorKind::BrokenPipe, "test listener closed")
                })
            })
        }
    }

    struct TestFactory;

    impl Factory for TestFactory {
        type Stream = DuplexStream;
        type Listener = TestListener;
        type Address = u8;

        fn connect(
            &self,
            _addr: Self::Address,
        ) -> Pin<Box<dyn Future<Output = io::Result<Self::Stream>> + Send>> {
            Box::pin(async {
                Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "not used by listener tests",
                ))
            })
        }

        fn listen(
            &self,
            _bind_addr: Option<Self::Address>,
        ) -> Pin<Box<dyn Future<Output = io::Result<Self::Listener>> + Send>> {
            Box::pin(async {
                Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "not used by listener tests",
                ))
            })
        }

        fn address(&self) -> Option<Self::Address> {
            None
        }
    }

    #[tokio::test]
    async fn completes_handshake_while_an_earlier_handshake_is_pending() {
        let local = NoiseIdentity::from_private([0x11; 32]);
        let remote = NoiseIdentity::from_private([0x22; 32]);
        let config = NoiseConfig::new(local);
        let remote_config = config_for(remote.clone());
        let (incoming_tx, incoming_rx) = mpsc::channel(4);
        let mut listener = NoiseListener::<TestFactory>::new(TestListener { incoming_rx }, config);

        let (stalled_lower, stalled_peer) = tokio::io::duplex(4096);
        incoming_tx.send((stalled_lower, Some(1))).await.unwrap();

        let (active_lower, active_peer) = tokio::io::duplex(4096);
        incoming_tx.send((active_lower, Some(2))).await.unwrap();
        let client_handshake = tokio::spawn(async move {
            crate::factory::perform_initiator_handshake(active_peer, &remote_config).await
        });

        let (stream, address) = timeout(Duration::from_secs(2), listener.accept())
            .await
            .expect("second handshake was blocked by the first")
            .unwrap();
        assert_eq!(address, Some(2));
        assert_eq!(
            stream.remote_static_key(),
            Some(remote.public_key().as_slice())
        );
        drop(stalled_peer);
        client_handshake.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn skips_failed_handshake_and_accepts_the_next_connection() {
        let local = NoiseIdentity::from_private([0x33; 32]);
        let remote = NoiseIdentity::from_private([0x44; 32]);
        let config = NoiseConfig::new(local);
        let remote_config = config_for(remote);
        let (incoming_tx, incoming_rx) = mpsc::channel(4);
        let mut listener = NoiseListener::<TestFactory>::new(TestListener { incoming_rx }, config);

        let (failed_lower, failed_peer) = tokio::io::duplex(4096);
        incoming_tx.send((failed_lower, Some(1))).await.unwrap();
        drop(failed_peer);

        let (active_lower, active_peer) = tokio::io::duplex(4096);
        incoming_tx.send((active_lower, Some(2))).await.unwrap();
        let client_handshake = tokio::spawn(async move {
            crate::factory::perform_initiator_handshake(active_peer, &remote_config).await
        });

        let (_, address) = timeout(Duration::from_secs(2), listener.accept())
            .await
            .expect("failed handshake prevented accepting the next connection")
            .unwrap();
        assert_eq!(address, Some(2));
        client_handshake.await.unwrap().unwrap();
    }

    fn config_for(identity: NoiseIdentity) -> NoiseConfig {
        NoiseConfig::new(identity)
    }
}
