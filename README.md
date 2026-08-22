# eventbus

A small single-threaded, in-process publish/subscribe event bus built to demonstrate:

- `EventBus<T>` generics
- `dyn Fn(&T)` trait-object subscriber storage
- a `SubscriberId` newtype
- `RefCell` interior mutability behind `&EventBus<T>`
- builder configuration
- a sealed extension trait with a built-in hook
- doctests, unit tests, and a public-API-only integration test

## Dispatch semantics

`publish` snapshots the callback `Rc`s before invoking any handler. Therefore:

- a subscriber added during dispatch does **not** receive the current event;
- a subscriber removed during dispatch **does** receive the current event if it was in the snapshot;
- all subscription changes made by callbacks are visible to the next `publish`.

This avoids holding a `RefCell` borrow while user code executes, which is important because user callbacks are allowed to call back into the bus.
