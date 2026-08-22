use eventbus::{DispatchStats, EventBus};
use std::cell::Cell;
use std::rc::Rc;

#[test]
fn public_api_supports_real_usage() {
    let stats = DispatchStats::new();

    let bus = EventBus::<String>::builder()
        .max_subscribers(2)
        .hook(stats.clone())
        .build();

    let received = Rc::new(Cell::new(0));
    let received_clone = received.clone();

    let id = bus.subscribe(move |event| {
        assert_eq!(event, "ping");
        received_clone.set(received_clone.get() + 1);
    });

    bus.publish("ping".into());

    assert_eq!(received.get(), 1);
    assert_eq!(bus.subscriber_count(), 1);
    assert_eq!(stats.last_dispatch_count(), 1);
    assert!(bus.unsubscribe(id));
}