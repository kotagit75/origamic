use crate::{
    discovery::PeerDiscovery,
    factory::Factory,
    ordering::{listener::OrderingListener, stream::OrderingStream},
};

#[derive(Clone)]
pub struct OrderingFactory<F: Factory> {
    inner: F,
}

impl<F: Factory> OrderingFactory<F> {
    pub fn new(inner: F) -> Self {
        Self { inner }
    }
}

impl<F: Factory> Factory for OrderingFactory<F> {
    type Address = F::Address;
    type Stream = OrderingStream;
    type Listener = OrderingListener<F>;

    fn connect(
        &self,
        addr: Self::Address,
    ) -> std::pin::Pin<Box<dyn Future<Output = std::io::Result<Self::Stream>> + Send>> {
        let future = self.inner.connect(addr);
        Box::pin(async move {
            let inner_stream = future.await?;
            Ok(OrderingStream::new(inner_stream))
        })
    }

    fn listen(
        &self,
        bind_addr: Option<Self::Address>,
    ) -> std::pin::Pin<Box<dyn Future<Output = std::io::Result<Self::Listener>> + Send>> {
        let future = self.inner.listen(bind_addr);
        Box::pin(async move { Ok(OrderingListener::new(future.await?)) })
    }

    fn address(&self) -> Option<Self::Address> {
        self.inner.address()
    }
}

impl<F: Factory + PeerDiscovery> PeerDiscovery for OrderingFactory<F> {
    type Address = <F as PeerDiscovery>::Address;
    fn known_peers(&self) -> Vec<Self::Address> {
        self.inner.known_peers()
    }
    fn subscribe_peers(&self) -> tokio::sync::broadcast::Receiver<Self::Address> {
        self.inner.subscribe_peers()
    }
}
