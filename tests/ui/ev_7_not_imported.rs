//! EV-7: a module that injects the emitter without importing it.

use pravel::prelude::*;
use pravel_event_emitter::EventEmitter;

/// A class that emits.
#[injectable]
pub struct Orders {
    events: Arc<EventEmitter>,
}

/// Does not import `EventEmitterModule`.
#[module(providers = [Orders])]
struct OrdersModule;

/// Does nothing.
fn main() {}
