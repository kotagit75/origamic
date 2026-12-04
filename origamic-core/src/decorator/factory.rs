//! Factory wrapper for decorating streams from a lower transport.

use std::sync::Arc;

use crate::{
    decorator::{listener::DecoratedListener, stream::Decorator},
    discovery::PeerDiscovery,
    factory::Factory,
    ordering::r#trait::Ordering,
};

/// Wraps a lower [`Factory`] and decorates its outgoing and accepted streams.
///
/// The lower factory's address type is preserved. Outgoing streams are passed
/// to [`Decorator::connect`], while accepted streams are passed to
/// [`Decorator::accept`]. This lets protocols perform different setup, such as
/// initiating or responding to a handshake, depending on connection direction.
pub struct DecoratedFactory<F: Factory, S: Decorator> {
    inner: F,
    decorator: Arc<S>,
}

impl<F: Factory + Clone, S: Decorator> Clone for DecoratedFactory<F, S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            decorator: Arc::clone(&self.decorator),
        }
    }
}

impl<F: Factory, S: Decorator> DecoratedFactory<F, S> {
    /// Creates a factory that decorates streams produced by `inner`.
    ///
    /// The decorator is shared between outgoing and incoming connections.
    pub fn with_decorator(inner: F, decorator: S) -> Self {
        Self {
            inner,
            decorator: Arc::new(decorator),
        }
    }

    /// Returns the decorator shared by this factory and its listeners.
    pub fn decorator(&self) -> &S {
        &self.decorator
    }
}

impl<F: Factory, S: Decorator> Factory for DecoratedFactory<F, S> {
    type Address = F::Address;
    type Stream = S::OutputStream<F::Stream>;
    type Listener = DecoratedListener<F, S>;

    fn connect(
        &self,
        addr: Self::Address,
    ) -> std::pin::Pin<Box<dyn Future<Output = std::io::Result<Self::Stream>> + Send>> {
        let future = self.inner.connect(addr);
        let decorator = self.decorator.clone();
        Box::pin(async move {
            let inner_stream = future.await?;
            decorator.connect(inner_stream).await
        })
    }

    fn listen(
        &self,
        bind_addr: Option<Self::Address>,
    ) -> std::pin::Pin<Box<dyn Future<Output = std::io::Result<Self::Listener>> + Send>> {
        let future = self.inner.listen(bind_addr);
        let decorator = self.decorator.clone();
        Box::pin(async move { Ok(Self::Listener::new(future.await?, decorator)) })
    }

    fn address(&self) -> Option<Self::Address> {
        self.inner.address()
    }
}

impl<F, S: Decorator> PeerDiscovery for DecoratedFactory<F, S>
where
    F: Factory + PeerDiscovery,
{
    type Address = <F as PeerDiscovery>::Address;
    fn known_peers(&self) -> Vec<Self::Address> {
        self.inner.known_peers()
    }
    fn subscribe_peers(&self) -> tokio::sync::broadcast::Receiver<Self::Address> {
        self.inner.subscribe_peers()
    }
}

impl<F, S: Decorator> Ordering for DecoratedFactory<F, S> where F: Factory + Ordering {}
