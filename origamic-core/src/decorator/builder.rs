use std::io;

use crate::{
    builder::NetworkBuilder,
    decorator::{factory::DecoratedFactory, stream::Decorator},
    factory::Factory,
};

pub trait DecoratedFactoryBuilderExt<A: Factory, S: Decorator> {
    fn decorate(
        self,
        decorator: S,
    ) -> NetworkBuilder<impl Future<Output = io::Result<DecoratedFactory<A, S>>> + Send>;
}

impl<A: Factory + Send, F: Future<Output = io::Result<A>> + Send, S: Decorator>
    DecoratedFactoryBuilderExt<A, S> for NetworkBuilder<F>
{
    fn decorate(
        self,
        decorator: S,
    ) -> NetworkBuilder<impl Future<Output = io::Result<DecoratedFactory<A, S>>> + Send> {
        self.layer(async |inner| Ok(DecoratedFactory::with_decorator(inner, decorator)))
    }
}
