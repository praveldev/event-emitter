//! EV-X2: the attribute in a block without a macro of pravel.

use pravel_event_emitter::on_event;

/// A class.
struct Listeners;

impl Listeners {
    /// Does nothing: the attribute is what fails.
    #[on_event("order.created")]
    fn handle(&self) {}
}

/// Does nothing.
fn main() {}
