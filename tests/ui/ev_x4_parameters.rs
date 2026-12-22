//! EV-X4: a method with two parameters, and one that returns something else.

use pravel::prelude::*;
use pravel_event_emitter::on_event;

/// An event.
#[derive(Clone)]
pub struct Created;

/// A class.
#[injectable]
impl Listeners {
    /// Takes two events, which is refused.
    #[on_event("order.created")]
    fn two(first: Created, second: Created) {
        let _ = (first, second);
    }

    /// Returns a number, which is refused.
    #[on_event("order.created")]
    fn number(event: Created) -> u8 {
        let _ = event;
        1
    }

    /// Returns a text, which is refused.
    #[on_event("order.created")]
    async fn text() -> String {
        String::new()
    }
}

/// Does nothing.
fn main() {}
