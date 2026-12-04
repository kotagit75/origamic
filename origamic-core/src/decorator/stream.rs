//! Stream decoration interface used by [`super::factory::DecoratedFactory`].

use std::io;

use crate::stream::IoStream;

/// Converts lower-layer streams into streams for the next protocol layer.
///
/// Implementations may wrap the stream, perform protocol setup, or both.
/// `connect` and `accept` are separate so a protocol can initiate a setup
/// exchange on outgoing connections and respond to it on accepted connections.
pub trait Decorator: Send + Sync + Unpin + 'static {
    /// Stream type exposed after decorating a lower-layer stream of type `S`.
    type OutputStream<S>: IoStream + Unpin + Send + 'static
    where
        S: IoStream + Unpin + Send + 'static;

    /// Decorates an outgoing stream created by the lower factory.
    ///
    /// # Errors
    ///
    /// Returns an error if stream setup or decoration fails.
    fn connect<S>(
        &self,
        stream: S,
    ) -> impl Future<Output = io::Result<Self::OutputStream<S>>> + Send
    where
        S: IoStream + Unpin + Send + 'static;

    /// Decorates a stream accepted by the lower listener.
    ///
    /// # Errors
    ///
    /// Returns an error if stream setup or decoration fails. The
    /// [`super::listener::DecoratedListener`] discards this connection and
    /// continues accepting streams.
    fn accept<S>(
        &self,
        stream: S,
    ) -> impl Future<Output = io::Result<Self::OutputStream<S>>> + Send
    where
        S: IoStream + Unpin + Send + 'static;
}
