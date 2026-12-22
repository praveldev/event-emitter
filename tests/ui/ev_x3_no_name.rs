//! EV-X3: the attribute without a name.

use pravel::prelude::*;
use pravel_event_emitter::on_event;

/// A class.
#[injectable]
impl Listeners {
    #[on_event]
    /// Does nothing: the attribute is what fails.
    fn handle() {}
}

/// Does nothing.
fn main() {}
