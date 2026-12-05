//! Factory alias and constructor extension for the ordered stream layer.

use crate::{
    decorator::factory::DecoratedFactory, factory::Factory, ordering::decorator::OrderingDecorator,
};

/// Factory that decorates lower-layer streams with ordered delivery.
///
/// This is an alias for `DecoratedFactory<F, OrderingDecorator>`, so it
/// preserves the lower factory's address and peer-discovery behavior while
/// supplying [`OrderingStream`](super::stream::OrderingStream) streams.
pub type OrderingFactory<F> = DecoratedFactory<F, OrderingDecorator>;

/// Constructs an [`OrderingFactory`] around a lower factory.
pub trait OrderingFactoryExt: Sized {
    /// The lower factory wrapped by this ordered factory.
    type Inner: Factory;

    /// Creates an ordered factory around `inner`.
    fn new(inner: Self::Inner) -> Self;
}

impl<F: Factory> OrderingFactoryExt for OrderingFactory<F> {
    type Inner = F;

    fn new(inner: Self::Inner) -> Self {
        Self::with_decorator(inner, OrderingDecorator::new())
    }
}
