//! Factory alias and constructor extension for stream logging.

use crate::{
    decorator::factory::DecoratedFactory, factory::Factory, logging::decorator::LoggingDecorator,
};

/// Factory that adds trace-level read/write byte-count events to its streams.
pub type LoggingFactory<F> = DecoratedFactory<F, LoggingDecorator>;

/// Constructs a [`LoggingFactory`] around a lower factory.
pub trait LoggingFactoryExt: Sized {
    /// The lower factory wrapped by this logging factory.
    type Inner: Factory;

    /// Wraps `inner` with [`LoggingDecorator`].
    fn new(inner: Self::Inner) -> Self;
}

impl<F: Factory> LoggingFactoryExt for LoggingFactory<F> {
    type Inner = F;

    fn new(inner: Self::Inner) -> Self {
        Self::with_decorator(inner, LoggingDecorator)
    }
}

#[cfg(test)]
mod tests {
    use std::{future::Future, io, pin::Pin};

    use tokio::io::DuplexStream;

    use super::*;
    use crate::{
        builder::NetworkBuilder, factory::Listener, logging::builder::LoggingFactoryBuilderExt,
    };

    struct TestFactory;

    struct TestListener;

    impl Listener for TestListener {
        type Stream = DuplexStream;
        type Address = ();

        fn accept(
            &mut self,
        ) -> Pin<
            Box<dyn Future<Output = io::Result<(Self::Stream, Option<Self::Address>)>> + Send + '_>,
        > {
            Box::pin(std::future::pending())
        }
    }

    impl Factory for TestFactory {
        type Stream = DuplexStream;
        type Listener = TestListener;
        type Address = ();

        fn connect(
            &self,
            _addr: Self::Address,
        ) -> Pin<Box<dyn Future<Output = io::Result<Self::Stream>> + Send>> {
            Box::pin(std::future::pending())
        }

        fn listen(
            &self,
            _bind_addr: Option<Self::Address>,
        ) -> Pin<Box<dyn Future<Output = io::Result<Self::Listener>> + Send>> {
            Box::pin(std::future::pending())
        }

        fn address(&self) -> Option<Self::Address> {
            None
        }
    }

    #[test]
    fn alias_uses_decorated_factory_constructor_extension() {
        let factory: LoggingFactory<TestFactory> = LoggingFactory::new(TestFactory);
        assert!(factory.address().is_none());
    }

    #[tokio::test]
    async fn network_builder_adds_logging_layer() {
        let factory = NetworkBuilder::new(TestFactory)
            .logging()
            .build()
            .await
            .unwrap();
        assert!(factory.address().is_none());
    }
}
