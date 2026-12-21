//! Protocol-neutral, keyed byte-stream sessions backed by messages.
//!
//! [`factory::SessionFactory`] implements `Factory` using caller-supplied
//! session policies and message events. [`registry`] provides the lower-level
//! keyed session table, while [`channel`] and [`message`] adapt its I/O halves.

pub mod channel;
pub mod factory;
pub mod message;
pub mod registry;
