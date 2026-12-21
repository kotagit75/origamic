use origamic_core::session::{
    self, channel::ChannelReader, factory::SessionFactory, message::MessageWriter,
    registry::SessionTable,
};
use std::any::TypeId;

#[test]
fn legacy_paths_reexport_the_same_types() {
    assert_eq!(
        TypeId::of::<ChannelReader>(),
        TypeId::of::<session::channel::ChannelReader>()
    );
    assert_eq!(
        TypeId::of::<SessionTable<u8>>(),
        TypeId::of::<session::registry::SessionTable<u8>>()
    );
}

#[allow(dead_code)]
fn legacy_factory_is_the_same<P: session::factory::SessionPolicy>(
    factory: SessionFactory<P>,
) -> session::factory::SessionFactory<P> {
    factory
}

#[allow(dead_code)]
fn legacy_message_writer_is_the_same<C: session::message::MessageEncoder>(
    writer: MessageWriter<C>,
) -> session::message::MessageWriter<C> {
    writer
}
