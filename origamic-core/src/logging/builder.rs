//! [`NetworkBuilder`] extension for adding stream logging.

use std::io;

use crate::{
    builder::NetworkBuilder,
    decorator::builder::DecoratedFactoryBuilderExt,
    factory::Factory,
    logging::{decorator::LoggingDecorator, factory::LoggingFactory},
};

/// Adds a [`LoggingFactory`] above the current factory in a network builder.
pub trait LoggingFactoryBuilderExt<A: Factory> {
    /// Adds trace-level read/write byte-count events to the current transport.
    ///
    /// # Errors
    ///
    /// Propagates any error produced by an earlier builder stage.
    fn logging(self) -> NetworkBuilder<impl Future<Output = io::Result<LoggingFactory<A>>> + Send>;
}

impl<A: Factory + Send, F: Future<Output = io::Result<A>> + Send> LoggingFactoryBuilderExt<A>
    for NetworkBuilder<F>
{
    fn logging(self) -> NetworkBuilder<impl Future<Output = io::Result<LoggingFactory<A>>> + Send> {
        self.decorate(LoggingDecorator)
    }
}
