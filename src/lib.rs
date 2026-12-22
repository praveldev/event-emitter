//! Events between the classes of a pravel application, the counterpart of `@nestjs/event-emitter`.
//!
//! A listener is a method of a class in `providers`, marked with `#[on_event]` under `#[injectable]`. The class
//! offers it with [`Discoverable`](pravel::Discoverable), and [`EventEmitterModule`] gives it to the
//! [`EventEmitter`] that other classes inject. By hand:
//!
//! ```
//! use std::sync::Arc;
//! use pravel::{Discoverable, Discovered, Result};
//! use pravel_event_emitter::on_event;
//!
//! #[derive(Clone)]
//! struct OrderCreated {
//!     order_id: i64,
//! }
//!
//! struct Mail;
//!
//! impl Mail {
//!     /// The listener.
//!     async fn confirm(&self, _event: OrderCreated) -> Result<()> { Ok(()) }
//! }
//!
//! impl Discoverable for Mail {
//!     /// Offers the listener.
//!     fn discover(self: &Arc<Self>, found: &mut Discovered) {
//!         let this = self.clone();
//!         on_event("order.created").bind(found, "Mail::confirm", move |event: OrderCreated| {
//!             let this = this.clone();
//!             async move { this.confirm(event).await }
//!         });
//!     }
//! }
//! ```
//!
//! Events stay inside the process and are not kept: work that must not be lost needs a queue.

mod emitter;
mod listener;
mod module;
mod name;

pub use emitter::EventEmitter;
pub use listener::{AnyEvent, Listener, ListenerFn, OnEvent, on_event};
pub use module::EventEmitterModule;
pub use name::{EventKey, EventName, ListenerName};

/// Compiles the Rust blocks of the README as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

/// Compiles the Rust blocks of the agent skill as doctests.
#[cfg(doctest)]
#[doc = include_str!("../skills/pravel-event-emitter/SKILL.md")]
pub struct SkillDoctests;
