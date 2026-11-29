use std::io;

use origamic_core::{
    builder::NetworkBuilder, factory::Factory, ordered::r#trait::Ordered, stream::IoStream,
};

use crate::{NoiseConfig, NoiseFactory, NoiseIdentity};

pub trait NoiseFactoryBuilderExt<O: Ordered + IoStream, A: Factory<Stream = O> + Send> {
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
    O: Ordered + IoStream + Send + Unpin + 'static,
    A: Factory<Stream = O> + Send,
    F: Future<Output = io::Result<A>> + Send,
> NoiseFactoryBuilderExt<O, A> for NetworkBuilder<F>
{
    fn noise(
        self,
        identity: NoiseIdentity,
    ) -> NetworkBuilder<impl Future<Output = io::Result<NoiseFactory<A>>> + Send> {
        self.layer(async |inner| Ok(NoiseFactory::new(inner, identity)))
    }

    fn noise_with_config(
        self,
        config: NoiseConfig,
    ) -> NetworkBuilder<impl Future<Output = io::Result<NoiseFactory<A>>> + Send> {
        self.layer(async |inner| Ok(NoiseFactory::with_config(inner, config)))
    }
}
