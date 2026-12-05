use std::io;

use origamic_core::{
    builder::NetworkBuilder, decorator::builder::DecoratedFactoryBuilderExt, factory::Factory,
    ordering::r#trait::Ordering, stream::IoStream,
};

use crate::{NoiseConfig, NoiseDecorator, NoiseFactory, NoiseIdentity};

pub trait NoiseFactoryBuilderExt<O: Ordering + IoStream, A: Factory<Stream = O> + Send> {
    fn noise(
        self,
        identity: NoiseIdentity,
    ) -> NetworkBuilder<impl Future<Output = io::Result<NoiseFactory<A>>> + Send>;

    fn noise_with_config(
        self,
        config: NoiseConfig,
    ) -> NetworkBuilder<impl Future<Output = io::Result<NoiseFactory<A>>> + Send>;
}

impl<
    O: Ordering + IoStream + Send + Unpin + 'static,
    A: Factory<Stream = O> + Send,
    F: Future<Output = io::Result<A>> + Send,
> NoiseFactoryBuilderExt<O, A> for NetworkBuilder<F>
{
    fn noise(
        self,
        identity: NoiseIdentity,
    ) -> NetworkBuilder<impl Future<Output = io::Result<NoiseFactory<A>>> + Send> {
        self.decorate(NoiseDecorator::new(NoiseConfig::new(identity)))
    }

    fn noise_with_config(
        self,
        config: NoiseConfig,
    ) -> NetworkBuilder<impl Future<Output = io::Result<NoiseFactory<A>>> + Send> {
        self.decorate(NoiseDecorator::new(config))
    }
}
