//! EV-X8: in a controller, with the request scope, and in two blocks of one class.

use pravel::prelude::*;
use pravel_event_emitter::on_event;

/// A controller.
#[controller("orders")]
impl OrdersController {
    /// Does nothing: the attribute is what fails.
    #[on_event("order.created")]
    fn handle() {}
}

/// A class of each request.
#[injectable(scope = REQUEST)]
impl PerRequest {
    /// Creates the class.
    fn new() -> Self {
        Self {}
    }

    /// Does nothing: the attribute is what fails.
    #[on_event("order.created")]
    fn handle() {}
}

/// A class with listeners in two blocks.
#[injectable]
pub struct Twice;

#[injectable]
impl Twice {
    /// Listens in the first block.
    #[on_event("order.created")]
    fn first() {}
}

#[injectable]
impl Twice {
    /// Listens in the second block.
    #[on_event("order.paid")]
    fn second() {}
}

/// Does nothing.
fn main() {}
