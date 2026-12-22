//! EV-X6: an `EventKey` of another type, at the listener and at the emitter.

use pravel::prelude::*;
use pravel_event_emitter::{EventEmitter, EventKey, on_event};

/// An event.
#[derive(Clone)]
pub struct Created;

/// Another event.
#[derive(Clone)]
pub struct Paid;

/// The name of the first event.
const CREATED: EventKey<Created> = EventKey::new("order.created");

/// A class.
#[injectable]
impl Listeners {
    /// Does nothing: the attribute is what fails.
    #[on_event(CREATED)]
    fn handle(event: Paid) {
        let _ = event;
    }
}

/// Emits the wrong type.
fn main() {
    EventEmitter::new().emit(CREATED, Paid);
}
