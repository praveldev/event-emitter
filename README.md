![Pravel Event Emitter: events between the classes of one process](assets/banner.png)

# Pravel Event Emitter

[![CI](https://github.com/praveldev/event-emitter/actions/workflows/ci.yml/badge.svg)](https://github.com/praveldev/event-emitter/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](Cargo.toml)

> **Status: in development and not ready for production.** `pravel-event-emitter` is an extension of [Pravel](https://github.com/praveldev/pravel), a Rust framework with the structure of NestJS. It is not on crates.io, and its API may change before 1.0.

`pravel-event-emitter` is the counterpart of `@nestjs/event-emitter`: events between the classes of one process. Every Rust block on this page is a doctest.

```toml
pravel-event-emitter = { git = "https://github.com/praveldev/event-emitter" }
```

## Emit and listen

NestJS:

```ts
@Injectable()
export class Mail {
  @OnEvent('order.created')
  confirm(event: OrderCreated) {}
}

// elsewhere
this.eventEmitter.emit('order.created', new OrderCreated(1));
```

pravel:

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

Without macros, a class offers its listeners itself, or `EventEmitter::add` takes one:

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

Inside a class, `impl Discoverable` with `on_event(..).bind(..)` is what `#[on_event]` writes, as for [jobs](https://github.com/praveldev/schedule).

## Options

| NestJS | pravel |
|---|---|
| `emit` | `emit(name, event)`: starts the listeners and returns at once |
| `emitAsync` | `emit_async`: waits for them |
| `'order.*'`, `'order.**'` | The same: `*` is one part of the name, `**` any number |
| A listener for several events of different types | A listener that takes `AnyEvent`, with `name()` and `payload::<T>()` |
| | `EventKey<T>`: a name with its type |

A listener takes the event or nothing, and returns `()` or a `Result`. `#[on_event]` needs `use pravel_event_emitter::on_event;`.

## Differences from NestJS

- The payload has a type. A listener whose type is another is skipped, and an error is logged.
- `emit` returns before any listener runs, and their order is not defined. NestJS calls a synchronous listener inside `emit`.
- Listeners that wait run side by side. One that blocks or computes for long before its first `.await` delays the other listeners of that event, and with `emit_async` the caller, as in NestJS: use `spawn_blocking` for such work.
- An error or a panic of a listener is logged and reaches neither the emitter nor the others. `emit_async` returns whether there was a listener, not their results.
- Guards, interceptors, pipes and filters do not run.
- Listeners are in place before the first `on_module_init`. Shutdown waits 10 seconds for running ones.

## Limits

Events stay in the process and are not kept: work that must not be lost needs a [queue](https://github.com/praveldev/queue).

## Not supported yet

The options of `forRoot` (`delimiter`, `wildcard`, `maxListeners`), the options of `@OnEvent` (`prependListener`, `suppressErrors`), `waitFor`, and arrays of names.

## For AI assistants

[skills/pravel-event-emitter](skills/pravel-event-emitter/SKILL.md) is an agent skill: one file with what an assistant needs to use this crate. Copy the folder to `.claude/skills/` of your project, or to the place where your tool looks for skills. Its Rust blocks run as tests. [AGENTS.md](AGENTS.md) is for assistants that work on this repository.

## Contributing

Issues and pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md). Report a vulnerability in private, as [SECURITY.md](SECURITY.md) describes. What changed is in the [changelog](CHANGELOG.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in `pravel-event-emitter` by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
