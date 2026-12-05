//! Decorator that adapts lower-layer streams to [`OrderingStream`].

use std::future::ready;

use crate::{decorator::stream::Decorator, ordering::stream::OrderingStream, stream::IoStream};

/// Adds sequencing, acknowledgements, and retransmission to each stream.
///
/// The same stream adapter is used for outgoing and accepted connections.
pub struct OrderingDecorator;

impl OrderingDecorator {
    /// Creates an ordering decorator.
    pub fn new() -> Self {
        OrderingDecorator
    }
}

impl Default for OrderingDecorator {
    fn default() -> Self {
        Self::new()
    }
}

impl Decorator for OrderingDecorator {
    type OutputStream<S>
        = OrderingStream
    where
        S: IoStream + Unpin + Send + 'static;

    fn accept<S>(
        &self,
        stream: S,
    ) -> impl Future<Output = std::io::Result<Self::OutputStream<S>>> + Send
    where
        S: IoStream + Unpin + Send + 'static,
    {
        ready(Ok(OrderingStream::new(stream)))
    }

    fn connect<S>(
        &self,
        stream: S,
    ) -> impl Future<Output = std::io::Result<Self::OutputStream<S>>> + Send
    where
        S: IoStream + Unpin + Send + 'static,
    {
        ready(Ok(OrderingStream::new(stream)))
    }
}
