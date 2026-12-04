use std::io;

use origamic_core::{
    builder::NetworkBuilder, factory::Factory, ordering::r#trait::Ordering, stream::IoStream,
};

use crate::{NoiseConfig, NoiseFactory, NoiseFactoryExt, NoiseIdentity};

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
        self.layer(async |inner| Ok(NoiseFactory::new(inner, identity)))
    }

    fn noise_with_config(
        self,
        config: NoiseConfig,
    ) -> NetworkBuilder<impl Future<Output = io::Result<NoiseFactory<A>>> + Send> {
        self.layer(async |inner| Ok(NoiseFactory::with_config(inner, config)))
    }
}
