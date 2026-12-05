//! Marker trait identifying streams with ordering behavior.

/// Marker for streams that provide ordering semantics.
///
/// This trait has no methods. It is used by factory-layer APIs to constrain
/// stream types that participate in ordered transport stacks.
pub trait Ordering {}
