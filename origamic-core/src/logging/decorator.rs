//! Logging decorator for stream read and write operations.

use std::future::ready;

use crate::{decorator::stream::Decorator, logging::stream::LoggingStream, stream::IoStream};

/// Adds `tracing` events for the number of bytes read and written on a stream.
///
/// Events are emitted at the `trace` level and never include payload contents.
#[derive(Clone, Copy, Debug, Default)]
pub struct LoggingDecorator;

impl Decorator for LoggingDecorator {
    type OutputStream<S>
        = LoggingStream<S>
    where
        S: IoStream + Unpin + Send + 'static;

    fn connect<S>(
        &self,
        stream: S,
    ) -> impl Future<Output = std::io::Result<Self::OutputStream<S>>> + Send
    where
        S: IoStream + Unpin + Send + 'static,
    {
        ready(Ok(LoggingStream::new(stream)))
    }

    fn accept<S>(
        &self,
        stream: S,
    ) -> impl Future<Output = std::io::Result<Self::OutputStream<S>>> + Send
    where
        S: IoStream + Unpin + Send + 'static,
    {
        ready(Ok(LoggingStream::new(stream)))
    }
}
