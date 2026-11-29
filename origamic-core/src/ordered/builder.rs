use std::io;

use crate::{builder::NetworkBuilder, factory::Factory, ordered::factory::OrderedFactory};

pub trait OrderedFactoryBuilderExt<A: Factory> {
    fn ordered(self) -> NetworkBuilder<impl Future<Output = io::Result<OrderedFactory<A>>> + Send>;
}

impl<A: Factory + Send, F: Future<Output = io::Result<A>> + Send> OrderedFactoryBuilderExt<A>
    for NetworkBuilder<F>
{
    fn ordered(self) -> NetworkBuilder<impl Future<Output = io::Result<OrderedFactory<A>>> + Send> {
        self.layer(async |inner| Ok(OrderedFactory::new(inner)))
    }
}
