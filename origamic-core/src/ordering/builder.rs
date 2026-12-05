//! [`NetworkBuilder`] extension for adding the ordered stream layer.

use std::io;

use crate::{
    builder::NetworkBuilder,
    factory::Factory,
    ordering::factory::{OrderingFactory, OrderingFactoryExt},
};

/// Adds an [`OrderingFactory`] above the current factory in a builder.
pub trait OrderingFactoryBuilderExt<A: Factory> {
    /// Adds ordered delivery and retransmission to the current transport.
    ///
    /// # Errors
    ///
    /// Propagates any error produced by an earlier builder stage.
    fn ordering(
        self,
    ) -> NetworkBuilder<impl Future<Output = io::Result<OrderingFactory<A>>> + Send>;
}

impl<A: Factory + Send, F: Future<Output = io::Result<A>> + Send> OrderingFactoryBuilderExt<A>
    for NetworkBuilder<F>
{
    fn ordering(
        self,
    ) -> NetworkBuilder<impl Future<Output = io::Result<OrderingFactory<A>>> + Send> {
        self.layer(async |inner| Ok(OrderingFactory::new(inner)))
    }
}
