//! EV-X5: an event that cannot be cloned.

use pravel::prelude::*;
use pravel_event_emitter::on_event;

/// An event.
pub struct Created;

/// A class.
#[injectable]
impl Listeners {
    /// Does nothing: the attribute is what fails.
    #[on_event("order.created")]
    fn handle(event: Created) {
        let _ = event;
    }
}

/// Does nothing.
fn main() {}
