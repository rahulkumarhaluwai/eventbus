//! A small, single-threaded, in-process publish/subscribe event bus.
//!
//! The bus stores callbacks behind `dyn Fn` and uses interior mutability so
//! that subscription management works through shared references.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_BUS_ID: AtomicU64 = AtomicU64::new(1);

/// Identifies one subscriber in an [`EventBus`].
///
/// This is intentionally a newtype instead of exposing a raw integer, so ids
/// cannot accidentally be confused with unrelated numeric values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SubscriberId(u64);

impl SubscriberId {
    fn new(bus_id: u64, local_id: u64) -> Self {
        Self((bus_id << 32) ^ local_id)
    }
}

impl From<SubscriberId> for u64 {
    fn from(id: SubscriberId) -> Self {
        id.0
    }
}

impl fmt::Display for SubscriberId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "subscriber-{}", self.0)
    }
}

/// A pluggable hook called after an event has been dispatched.
///
/// This extension point is sealed for now. That keeps the hook contract under
/// the crate's control while still allowing built-in behavior to be composed.
pub trait DispatchHook: private::Sealed {
    /// Runs after `publish` has selected and invoked its subscribers.
    fn after_dispatch(&self, subscriber_count: usize);
}

mod private {
    pub trait Sealed {}
}

/// Built-in hook that records the number of subscribers reached by each
/// publish call.
#[derive(Default, Debug)]
pub struct DispatchStats {
    last_dispatch_count: Rc<RefCell<usize>>,
}

impl Clone for DispatchStats {
    fn clone(&self) -> Self {
        Self {
            last_dispatch_count: Rc::clone(&self.last_dispatch_count),
        }
    }
}

impl DispatchStats {
    /// Creates an empty statistics hook.
    pub fn new() -> Self {
        Self {
            last_dispatch_count: Rc::new(RefCell::new(0)),
        }
    }

    /// Returns the number of callbacks dispatched by the most recent publish.
    pub fn last_dispatch_count(&self) -> usize {
        *self.last_dispatch_count.borrow()
    }
}

impl private::Sealed for DispatchStats {}
impl DispatchHook for DispatchStats {
    fn after_dispatch(&self, subscriber_count: usize) {
        *self.last_dispatch_count.borrow_mut() = subscriber_count;
    }
}

impl private::Sealed for Rc<DispatchStats> {}

type Handler<T> = Rc<dyn Fn(&T)>;

struct Subscriber<T> {
    handler: Handler<T>,
}

struct Inner<T> {
    subscribers: RefCell<BTreeMap<SubscriberId, Subscriber<T>>>,
    next_id: RefCell<u64>,
    max_subscribers: Option<usize>,
    hook: Option<Rc<dyn DispatchHook>>,
    bus_id: u64,
}

/// A single-threaded publish/subscribe event bus.
///
/// `EventBus<T>` is generic over the event payload type. Subscribers are
/// ordinary closures, stored as trait objects, and can be added or removed
/// through `&EventBus<T>` thanks to interior mutability.
///
/// # Example
///
/// ```
/// use eventbus::EventBus;
/// use std::cell::Cell;
/// use std::rc::Rc;
///
/// let bus = EventBus::<String>::builder().max_subscribers(4).build();
/// let seen = Rc::new(Cell::new(0));
/// let seen_by_handler = Rc::clone(&seen);
///
/// let id = bus.subscribe(move |message| {
///     assert_eq!(message, "hello");
///     seen_by_handler.set(seen_by_handler.get() + 1);
/// });
///
/// assert_eq!(bus.subscriber_count(), 1);
/// bus.publish("hello".to_owned());
/// assert_eq!(seen.get(), 1);
/// bus.unsubscribe(id);
/// assert_eq!(bus.subscriber_count(), 0);
/// ```
pub struct EventBus<T> {
    inner: Inner<T>,
}

/// Constructs an [`EventBus`] with explicit configuration.
pub struct EventBusBuilder<T> {
    max_subscribers: Option<usize>,
    hook: Option<Rc<dyn DispatchHook>>,
    _marker: std::marker::PhantomData<fn(T)>,
}

impl<T> Default for EventBusBuilder<T> {
    fn default() -> Self {
        Self {
            max_subscribers: None,
            hook: None,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<T> EventBusBuilder<T> {
    /// Creates a builder using the default configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Limits how many subscribers may be registered at once.
    pub fn max_subscribers(mut self, max: usize) -> Self {
        self.max_subscribers = Some(max);
        self
    }

    /// Installs a built-in dispatch hook.
    pub fn hook<H: DispatchHook + 'static>(mut self, hook: H) -> Self {
        self.hook = Some(Rc::new(hook));
        self
    }

    /// Builds the event bus.
    pub fn build(self) -> EventBus<T> {
        EventBus {
            inner: Inner {
                subscribers: RefCell::new(BTreeMap::new()),
                next_id: RefCell::new(0),
                max_subscribers: self.max_subscribers,
                hook: self.hook,
                bus_id: NEXT_BUS_ID.fetch_add(1, Ordering::Relaxed),
            },
        }
    }
}

impl<T> EventBus<T> {
    /// Returns a builder for configuring and constructing an event bus.
    pub fn builder() -> EventBusBuilder<T> {
        EventBusBuilder::new()
    }

    /// Subscribes a callback and returns its unique [`SubscriberId`].
    ///
    /// # Panics
    ///
    /// Panics if the configured maximum subscriber count has been reached.
    pub fn subscribe<F>(&self, handler: F) -> SubscriberId
    where
        F: Fn(&T) + 'static,
    {
        let mut subscribers = self.inner.subscribers.borrow_mut();
        if let Some(max) = self.inner.max_subscribers {
            assert!(
                subscribers.len() < max,
                "event bus subscriber limit ({max}) reached"
            );
        }

        let mut next_id = self.inner.next_id.borrow_mut();
        *next_id += 1;
        let id = SubscriberId::new(self.inner.bus_id, *next_id);
        subscribers.insert(
            id,
            Subscriber {
                handler: Rc::new(handler),
            },
        );
        id
    }

    /// Removes a subscriber and returns whether an active subscription was
    /// actually removed.
    pub fn unsubscribe(&self, id: SubscriberId) -> bool
    {
        self.inner
            .subscribers
            .borrow_mut()
            .remove(&id)
            .is_some()
    }

    /// Publishes an event to every subscriber that was active when dispatch
    /// started.
    ///
    /// Subscription changes made from inside a callback do not affect the
    /// current dispatch. A newly subscribed handler waits until the next
    /// publish, while a handler unsubscribed during dispatch still receives
    /// the current event because its callback was already snapshotted.
    pub fn publish(&self, event: T) {
        let handlers: Vec<Handler<T>> = self
            .inner
            .subscribers
            .borrow()
            .values()
            .map(|subscriber| Rc::clone(&subscriber.handler))
            .collect();

        for handler in &handlers {
            handler(&event);
        }

        if let Some(hook) = &self.inner.hook {
            hook.after_dispatch(handlers.len());
        }
    }

    /// Returns the number of currently registered subscribers.
    pub fn subscriber_count(&self) -> usize {
        self.inner.subscribers.borrow().len()
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::rc::Rc;

    #[test]
    fn subscribe_publish_and_count() {
        let bus = EventBus::builder().build();
        let seen = Rc::new(RefCell::new(Vec::new()));

        let a = Rc::clone(&seen);
        bus.subscribe(move |event: &i32| a.borrow_mut().push(*event + 1));
        let b = Rc::clone(&seen);
        bus.subscribe(move |event: &i32| b.borrow_mut().push(*event + 2));

        assert_eq!(bus.subscriber_count(), 2);
        bus.publish(10);
        let mut values = seen.borrow().clone();
        values.sort_unstable();
        assert_eq!(values, vec![11, 12]);
    }

    #[test]
    fn unsubscribe_removes_only_the_target() {
        let bus = EventBus::builder().build();
        let count = Rc::new(RefCell::new(0));

        let a = Rc::clone(&count);
        let first = bus.subscribe(move |_: &()| *a.borrow_mut() += 1);
        let b = Rc::clone(&count);
        let second = bus.subscribe(move |_: &()| *b.borrow_mut() += 1);

        assert!(bus.unsubscribe(first));
        assert!(!bus.unsubscribe(first));
        assert_eq!(bus.subscriber_count(), 1);
        bus.publish(());
        assert_eq!(*count.borrow(), 1);
        assert!(bus.unsubscribe(second));
    }

    #[test]
    fn max_subscribers_is_enforced() {
        let bus = EventBus::<()>::builder().max_subscribers(1).build();
        bus.subscribe(|_| {});
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            bus.subscribe(|_| {});
        }));
        assert!(result.is_err());
    }

    #[test]
    fn subscriber_id_can_be_converted_for_logging() {
        let bus = EventBus::<()>::builder().build();
        let id = bus.subscribe(|_| {});
        let raw: u64 = id.into();
        assert!(raw > 0);
    }

    #[test]
    fn ids_are_unique_between_buses() {
        let a = EventBus::<()>::builder().build();
        let b = EventBus::<()>::builder().build();
        let id_a = a.subscribe(|_| {});
        let id_b = b.subscribe(|_| {});
        assert_ne!(id_a, id_b);
    }

    #[test]
    fn nested_subscribe_during_publish_is_deferred() {
        let bus = Rc::new(EventBus::builder().build());
        let calls = Rc::new(RefCell::new(Vec::new()));
        let bus_for_callback = Rc::clone(&bus);
        let calls_for_callback = Rc::clone(&calls);

        bus.subscribe(move |event: &i32| {
            calls_for_callback.borrow_mut().push(*event);
            bus_for_callback.subscribe(|_| {});
        });

        bus.publish(1);
        assert_eq!(bus.subscriber_count(), 2);
        assert_eq!(&*calls.borrow(), &[1]);

        bus.publish(2);
        assert_eq!(calls.borrow().len(), 2);
    }

    #[test]
    fn nested_unsubscribe_during_publish_does_not_skip_snapshot() {
        let bus = Rc::new(EventBus::builder().build());
        let calls = Rc::new(RefCell::new(Vec::new()));

        let second_id = Rc::new(RefCell::new(None));
        let second_id_for_first = Rc::clone(&second_id);
        let bus_for_first = Rc::clone(&bus);
        let calls_for_first = Rc::clone(&calls);
        bus.subscribe(move |event: &i32| {
            calls_for_first.borrow_mut().push((1, *event));
            if let Some(id) = *second_id_for_first.borrow() {
                bus_for_first.unsubscribe(id);
            }
        });

        let calls_for_second = Rc::clone(&calls);
        let id = bus.subscribe(move |event: &i32| {
            calls_for_second.borrow_mut().push((2, *event));
        });
        *second_id.borrow_mut() = Some(id);

        bus.publish(7);
        assert_eq!(&*calls.borrow(), &[(1, 7), (2, 7)]);
        assert_eq!(bus.subscriber_count(), 1);

        bus.publish(8);
        assert_eq!(&*calls.borrow(), &[(1, 7), (2, 7), (1, 8)]);
    }

    #[test]
    fn built_in_hook_tracks_last_dispatch() {
        let stats = DispatchStats::new();
        let bus = EventBus::builder().hook(stats.clone()).build();
        bus.subscribe(|_: &()| {});
        bus.publish(());
        assert_eq!(stats.last_dispatch_count(), 1);
    }

}
