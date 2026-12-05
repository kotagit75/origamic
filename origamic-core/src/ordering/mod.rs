//! Ordered, reliable byte-stream transport layered over any [`Factory`].
//!
//! [`OrderingFactory`] decorates the lower factory's streams with
//! [`OrderingStream`]. It splits byte streams into sequenced packets, buffers
//! out-of-order data, acknowledges received packets, and retransmits
//! unacknowledged packets. This adds ordering and retransmission behavior above
//! the lower transport; it does not change the lower factory's address type.
//!
//! The [`OrderingFactoryBuilderExt`] trait adds the `.ordering()` layer to a
//! [`NetworkBuilder`].
//!
//! [`Factory`]: crate::factory::Factory
//! [`OrderingFactory`]: factory::OrderingFactory
//! [`OrderingStream`]: stream::OrderingStream
//! [`OrderingFactoryBuilderExt`]: builder::OrderingFactoryBuilderExt
//! [`NetworkBuilder`]: crate::builder::NetworkBuilder

pub mod builder;
pub mod decorator;
pub mod factory;
pub mod packet;
pub mod state;
pub mod stream;
pub mod r#trait;
