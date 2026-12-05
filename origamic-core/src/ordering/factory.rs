use crate::{
    decorator::factory::DecoratedFactory, factory::Factory, ordering::decorator::OrderingDecorator,
};

pub type OrderingFactory<F> = DecoratedFactory<F, OrderingDecorator>;

pub trait OrderingFactoryExt: Sized {
    type Inner: Factory;
    fn new(inner: Self::Inner) -> Self;
}
impl<F: Factory> OrderingFactoryExt for OrderingFactory<F> {
    type Inner = F;

    fn new(inner: Self::Inner) -> Self {
        Self::with_decorator(inner, OrderingDecorator::new())
    }
}
