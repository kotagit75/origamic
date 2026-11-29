use crate::{
    factory::{Factory, Listener},
    ordered::stream::OrderedStream,
};

pub struct OrderedListener<F: Factory> {
    inner: F::Listener,
}

impl<F: Factory> OrderedListener<F> {
    pub fn new(inner: F::Listener) -> Self {
        Self { inner }
    }
}

impl<F: Factory> Listener for OrderedListener<F> {
    type Stream = OrderedStream;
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
            Ok((OrderedStream::new(stream), address))
        })
    }
}
