use std::future::ready;

use crate::{decorator::stream::Decorator, ordering::stream::OrderingStream, stream::IoStream};

pub struct OrderingDecorator {}

impl OrderingDecorator {
    pub fn new() -> Self {
        OrderingDecorator {}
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
