//! Transport stream decorators.
//!
//! This module provides a wrapper for [`crate::factory::Factory`]
//! implementations. A [`stream::Decorator`] converts lower-layer streams into
//! decorated streams and can use separate setup procedures for outgoing and
//! accepted connections. [`factory::DecoratedFactory`] applies it to both
//! directions while preserving the lower factory's address type.

pub mod builder;
pub mod factory;
pub mod listener;
pub mod stream;
