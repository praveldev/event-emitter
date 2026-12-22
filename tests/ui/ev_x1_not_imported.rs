//! EV-X1: the function of the attribute is not imported.

use pravel::prelude::*;

/// A class.
#[injectable]
impl Listeners {
    /// Does nothing: the attribute is what fails.
    #[on_event("order.created")]
    fn handle() {}
}

/// Does nothing.
fn main() {}
