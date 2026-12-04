//! Listener wrapper for decorated transport streams.

use std::sync::Arc;

use tokio::task::JoinSet;

use crate::{
    decorator::stream::Decorator,
    factory::{Factory, Listener},
};

/// Listener that concurrently decorates streams accepted by a lower listener.
///
/// Up to 32 streams can be undergoing decoration concurrently. If decoration
/// fails for a connection, that connection is discarded and the listener
/// continues waiting for another successfully decorated stream. Errors from
/// the lower listener are returned to the caller.
pub struct DecoratedListener<F: Factory, S: Decorator> {
    inner: F::Listener,
    stream_decorator: Arc<S>,
    decorating: JoinSet<std::io::Result<(S::OutputStream<F::Stream>, Option<F::Address>)>>,
}

impl<F: Factory, S: Decorator> DecoratedListener<F, S> {
    const MAX_CONCURRENT_DECORATIONS: usize = 32;

    /// Creates a listener that decorates accepted streams using `decorator`.
    ///
    /// The decorator is shared with the corresponding
    /// [`DecoratedFactory`](super::factory::DecoratedFactory).
    pub fn new(inner: F::Listener, decorator: Arc<S>) -> Self {
        Self {
            inner,
            stream_decorator: decorator,
            decorating: JoinSet::new(),
        }
    }
}

impl<F: Factory, S: Decorator> Listener for DecoratedListener<F, S> {
    type Stream = S::OutputStream<F::Stream>;
    type Address = F::Address;

    /// Returns the next successfully decorated stream and its lower-layer
    /// peer address.
    ///
    /// Streams are decorated concurrently, up to 32 at a time. A decoration
    /// error drops only its associated stream and is not returned here.
    /// Errors from the lower listener are returned.
    fn accept(
        &mut self,
    ) -> std::pin::Pin<
        Box<
            dyn Future<Output = std::io::Result<(Self::Stream, Option<Self::Address>)>> + Send + '_,
        >,
    > {
        Box::pin(async move {
            loop {
                if self.decorating.len() >= Self::MAX_CONCURRENT_DECORATIONS {
                    if let Some(result) = self.decorating.join_next().await {
                        match result {
                            Ok(Ok(stream)) => return Ok(stream),
                            Ok(Err(_)) => continue,
                            Err(error) => return Err(std::io::Error::other(error)),
                        }
                    }
                }

                tokio::select! {
                    decorated = self.decorating.join_next(), if !self.decorating.is_empty() => {
                        match decorated {
                            Some(Ok(Ok(stream))) => return Ok(stream),
                            Some(Ok(Err(_))) => continue,
                            Some(Err(error)) => return Err(std::io::Error::other(error)),
                            None => continue,
                        }
                    }
                    accepted = self.inner.accept() => {
                        let (stream, address) = accepted?;
                        let decorator = Arc::clone(&self.stream_decorator);
                        self.decorating.spawn(async move {
                            decorator.accept(stream).await.map(|stream| (stream, address))
                        });
                    }
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        io,
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use tokio::{
        io::DuplexStream,
        sync::{Notify, mpsc},
        time::{Duration, timeout},
    };

    use super::*;
    use crate::{factory::Factory, stream::IoStream};

    struct TestFactory;

    struct TestListener {
        incoming: mpsc::Receiver<(DuplexStream, Option<u8>)>,
    }

    impl Listener for TestListener {
        type Stream = DuplexStream;
        type Address = u8;

        fn accept(
            &mut self,
        ) -> Pin<
            Box<dyn Future<Output = io::Result<(Self::Stream, Option<Self::Address>)>> + Send + '_>,
        > {
            Box::pin(async move {
                self.incoming.recv().await.ok_or_else(|| {
                    io::Error::new(io::ErrorKind::BrokenPipe, "test listener closed")
                })
            })
        }
    }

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

    struct GatedDecorator {
        calls: AtomicUsize,
        release_first: Arc<Notify>,
    }

    impl Decorator for GatedDecorator {
        type OutputStream<S>
            = S
        where
            S: IoStream + Unpin + Send + 'static;

        fn connect<S>(
            &self,
            stream: S,
        ) -> impl Future<Output = io::Result<Self::OutputStream<S>>> + Send
        where
            S: IoStream + Unpin + Send + 'static,
        {
            async move { Ok(stream) }
        }

        fn accept<S>(
            &self,
            stream: S,
        ) -> impl Future<Output = io::Result<Self::OutputStream<S>>> + Send
        where
            S: IoStream + Unpin + Send + 'static,
        {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            let release_first = Arc::clone(&self.release_first);
            async move {
                if call == 0 {
                    release_first.notified().await;
                }
                Ok(stream)
            }
        }
    }

    struct FailFirstDecorator {
        calls: AtomicUsize,
        failed: Arc<Notify>,
    }

    impl Decorator for FailFirstDecorator {
        type OutputStream<S>
            = S
        where
            S: IoStream + Unpin + Send + 'static;

        fn connect<S>(
            &self,
            stream: S,
        ) -> impl Future<Output = io::Result<Self::OutputStream<S>>> + Send
        where
            S: IoStream + Unpin + Send + 'static,
        {
            async move { Ok(stream) }
        }

        fn accept<S>(
            &self,
            stream: S,
        ) -> impl Future<Output = io::Result<Self::OutputStream<S>>> + Send
        where
            S: IoStream + Unpin + Send + 'static,
        {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            let failed = Arc::clone(&self.failed);
            async move {
                if call == 0 {
                    failed.notify_one();
                    Err(io::Error::new(
                        io::ErrorKind::ConnectionAborted,
                        "test decoration failed",
                    ))
                } else {
                    Ok(stream)
                }
            }
        }
    }

    #[tokio::test]
    async fn decorates_accepted_streams_concurrently() {
        let (incoming_tx, incoming_rx) = mpsc::channel(2);
        let decorator = Arc::new(GatedDecorator {
            calls: AtomicUsize::new(0),
            release_first: Arc::new(Notify::new()),
        });
        let mut listener = DecoratedListener::<TestFactory, _>::new(
            TestListener {
                incoming: incoming_rx,
            },
            decorator.clone(),
        );

        let (slow_stream, _slow_peer) = tokio::io::duplex(16);
        incoming_tx.send((slow_stream, Some(1))).await.unwrap();
        let (fast_stream, _fast_peer) = tokio::io::duplex(16);
        incoming_tx.send((fast_stream, Some(2))).await.unwrap();

        let (_, address) = timeout(Duration::from_secs(2), listener.accept())
            .await
            .expect("second decoration was blocked by the first")
            .unwrap();
        assert_eq!(address, Some(2));

        decorator.release_first.notify_one();
    }

    #[tokio::test]
    async fn skips_a_failed_decoration_and_accepts_the_next_stream() {
        let (incoming_tx, incoming_rx) = mpsc::channel(2);
        let failed = Arc::new(Notify::new());
        let decorator = Arc::new(FailFirstDecorator {
            calls: AtomicUsize::new(0),
            failed: Arc::clone(&failed),
        });
        let mut listener = DecoratedListener::<TestFactory, _>::new(
            TestListener {
                incoming: incoming_rx,
            },
            decorator,
        );

        let (failed_stream, _failed_peer) = tokio::io::duplex(16);
        incoming_tx.send((failed_stream, Some(1))).await.unwrap();
        let accept_task = tokio::spawn(async move { listener.accept().await });
        failed.notified().await;
        let (next_stream, _next_peer) = tokio::io::duplex(16);
        incoming_tx.send((next_stream, Some(2))).await.unwrap();

        let (_, address) = timeout(Duration::from_secs(2), accept_task)
            .await
            .expect("failed decoration stopped the listener")
            .expect("listener task panicked")
            .unwrap();
        assert_eq!(address, Some(2));
    }
}
