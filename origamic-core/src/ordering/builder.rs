use std::io;

use crate::{
    builder::NetworkBuilder,
    factory::Factory,
    ordering::factory::{OrderingFactory, OrderingFactoryExt},
};

pub trait OrderingFactoryBuilderExt<A: Factory> {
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
