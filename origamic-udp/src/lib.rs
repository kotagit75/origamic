//! UDP transport adapter for the origamic overlay network.
//!
//! [`factory::UdpFactory`] implements the core
//! [`Factory`](origamic_core::factory::Factory) abstraction by carrying writes
//! as UDP datagrams and demultiplexing inbound datagrams by remote address.
//! UDP does not guarantee delivery, ordering, or uniqueness.
//!
//! # Usage
//!
//! ```no_run
//! use origamic_udp::factory::UdpFactory;
//!
//! let factory = UdpFactory::listening("0.0.0.0:9000".parse().unwrap());
//! ```

pub mod builder;
pub mod factory;
pub mod listener;
pub mod prelude;
pub mod stream;
