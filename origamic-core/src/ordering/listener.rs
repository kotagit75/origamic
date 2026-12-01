use crate::{
    factory::{Factory, Listener},
    ordering::stream::OrderingStream,
};

pub struct OrderingListener<F: Factory> {
    inner: F::Listener,
}

impl<F: Factory> OrderingListener<F> {
    pub fn new(inner: F::Listener) -> Self {
        Self { inner }
    }
}

impl<F: Factory> Listener for OrderingListener<F> {
    type Stream = OrderingStream;
    type Address = F::Address;

    fn accept(
        &mut self,
    ) -> std::pin::Pin<
        Box<
            dyn Future<Output = std::io::Result<(Self::Stream, Option<Self::Address>)>> + Send + '_,
        >,
    > {
        Box::pin(async move {
            let (stream, address) = self.inner.accept().await?;
            Ok((OrderingStream::new(stream), address))
        })
    }
}
