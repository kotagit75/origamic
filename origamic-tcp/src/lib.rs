//! TCP transport adapter for the origamic overlay network.
//!
//! This crate provides [`factory::TcpFactory`], which implements the
//! [`Factory`](origamic_core::factory::Factory) trait using standard TCP
//! connections. It is the default lower-level transport for an
//! [`OverlayContext`](origamic_core::overlay::context::OverlayContext).
//! Connections are exposed as [`stream::TcpStreamAdapter`]s, which implement
//! `origamic_core::ordering::r#trait::Ordering` for use with ordering-aware
//! layers.
//!
//! # Usage
//!
//! ```no_run
//! use origamic_tcp::factory::TcpFactory;
//!
//! # #[tokio::main]
//! # async fn main() -> std::io::Result<()> {
//! let factory = TcpFactory::listening("0.0.0.0:8080".parse().unwrap());
//! # Ok(())
//! # }
//! ```

pub mod builder;
pub mod factory;
pub mod listener;
pub mod prelude;
pub mod stream;
