---
name: pravel-event-emitter
description: "In-process events for pravel (Rust), the counterpart of @nestjs/event-emitter. Use for EventEmitter, emit, emitAsync, @OnEvent listeners, wildcard event names, or decoupling classes of one application."
---

# pravel-event-emitter

## Install

```toml
pravel-event-emitter = { git = "https://github.com/praveldev/event-emitter" }
```

Or `pravel add pravel-event-emitter`. No features. Testing also needs `pravel-testing`.

## Minimal example

```rust
use std::sync::atomic::{AtomicI64, Ordering};

use pravel::prelude::*;
use pravel_event_emitter::{EventEmitter, EventEmitterModule, on_event};

/// What happened. A listener gets a clone.
#[derive(Clone)]
pub struct OrderCreated {
    /// Id of the order.
    pub order_id: i64,
}

/// Listens.
pub struct Mail {
    last: AtomicI64,
}

#[injectable]
impl Mail {
    /// Has sent nothing.
    pub fn new() -> Self {
        Self { last: AtomicI64::new(0) }
    }

    /// Runs for every `order.created`.
    #[on_event("order.created")]
    async fn confirm(&self, event: OrderCreated) {
        self.last.store(event.order_id, Ordering::SeqCst);
    }
}

/// The application.
#[module(imports = [EventEmitterModule], providers = [Mail], exports = [Mail, EventEmitter])]
pub struct AppModule;

/// Emits and waits for the listeners.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let mut app = Factory::create_application_context::<AppModule>().await?;
    let heard = app.get::<EventEmitter>().emit_async("order.created", OrderCreated { order_id: 7 }).await;
    assert!(heard);
    assert_eq!(app.get::<Mail>().last.load(Ordering::SeqCst), 7);
    app.close().await
}
```

## Common tasks

| Task | Code |
|---|---|
| Emit from a class | module imports `EventEmitterModule`; `fn constructor(events: EventEmitter);` |
| Start listeners and go on | `self.events.emit("order.created", event)` |
| Wait for listeners | `self.events.emit_async("order.created", event).await` |
| Listen | `#[on_event("order.created")]` on a method of an `#[injectable]` class in `providers`; needs `use pravel_event_emitter::on_event;` |
| Wildcards | `"order.*"` (one part), `"order.**"` (any number of parts, also none) |
| Several payload types | a listener that takes `AnyEvent`: `event.name()`, `event.payload::<T>()` |
| Listener signature | takes the event or nothing; returns `()` or a `Result` |
| Typed name | `const PAID: EventKey<OrderPaid> = EventKey::new("order.paid");`, used in both `emit` and `#[on_event(PAID)]` |

A typed name, and a listener added by hand:

```rust
use pravel_event_emitter::{EventEmitter, EventKey, on_event};

/// What happened.
#[derive(Clone)]
struct OrderCreated;

/// A name that belongs to one type: an emitter and a listener that disagree do not compile.
const ORDER_CREATED: EventKey<OrderCreated> = EventKey::new("order.created");

/// Adds a listener by hand.
#[pravel::main]
async fn main() {
    let emitter = EventEmitter::new();
    emitter.add(on_event(ORDER_CREATED).listener("log", |_event: OrderCreated| async {}));
    assert!(emitter.emit_async(ORDER_CREATED, OrderCreated).await);
}
```

Without the macro, a class implements `pravel::Discoverable` and calls `on_event(..).bind(found, "Class::method", closure)`.

## Rules that are easy to get wrong

- Guards, interceptors, pipes and filters do not run for listeners.
- An error or panic of a listener is only logged. It never reaches the emitter; `emit_async` returns only whether there was a listener.
- A listener whose payload type differs from the emitted one is skipped with an error in the log. The compiler catches this only with `EventKey`.
- The payload type must be `Send + Sync + 'static`, and `Clone` for a listener to take it.
- `emit` returns before any listener runs. Listener order is not defined.
- A listener that blocks or computes for long before its first `.await` delays the others (and the caller of `emit_async`): use `spawn_blocking`.
- Events are not persisted. Work that must not be lost needs a queue (`pravel-queue`).
- Shutdown waits at most 10 seconds for running listeners.
- An empty event name, or an empty part such as `"order..created"`, in a listener stops the start.
- A class with listeners must be in `providers` of a module of the application.

## Testing

Start a context so that listeners are installed, emit with `emit_async`, then check the effect, as in the example. With `pravel-testing`:

```text
let module = Test::create_testing_module::<AppModule>()
    .override_provider::<Mailer>()
    .use_value(Arc::new(fake_mailer))
    .compile()
    .await?;
let context = module.create_application_context().await?;
context.get::<EventEmitter>().emit_async("order.created", OrderCreated { order_id: 7 }).await;
```

`Mailer` stands for a dependency of your listener. `override_provider::<EventEmitter>()` with `Arc::new(EventEmitter::new())` replaces the emitter; keep the `Arc` to add probe listeners with `add`.

## Do not

| NestJS habit | Write instead |
|---|---|
| `EventEmitterModule.forRoot()` | `imports = [EventEmitterModule]` |
| `eventEmitter: EventEmitter2` | `fn constructor(events: EventEmitter);` |
| Relying on a synchronous listener finishing inside `emit` | `emit_async(..).await` |
| Using the return value of `emitAsync` | have the caller call a service directly |
| `this.event` | take `AnyEvent` and call `name()` |
| `@OnEvent(['a', 'b'])` | one `#[on_event]` method for each name, or a wildcard |

Not supported: options of `forRoot` (`delimiter`, `wildcard`, `maxListeners`), options of `@OnEvent` (`prependListener`, `suppressErrors`), `waitFor`, arrays of names.
