//! Names of events: what an emitter says and what a listener waits for.

use std::{fmt, marker::PhantomData};

/// Prevents implementing [`ListenerName`] outside this crate.
pub(crate) mod sealed {
    /// Marker of the types that name events.
    pub trait Name {}
}

/// Something that names events: a `&str` or an [`EventKey`] (the first argument of `@OnEvent`). Sealed.
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not name events",
    note = "use a `&str`, such as `\"order.created\"`, or an `EventKey`"
)]
pub trait ListenerName: sealed::Name {
    /// Returns the name.
    fn name(&self) -> &str;
}

/// A name for events with a payload of type `E`: a `&str`, for any type, or an [`EventKey<E>`]. Sealed.
/// NestJS has no counterpart: names are not typed there.
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not name an event of type `{E}`",
    label = "the event has another type",
    note = "an `EventKey<T>` names events of type `T` only"
)]
pub trait EventName<E>: ListenerName {}

/// A name that belongs to one type, so that an emitter and a listener that disagree do not compile. NestJS has no
/// counterpart.
///
/// ```
/// # use pravel_event_emitter::{EventEmitter, EventKey};
/// struct OrderCreated;
/// const ORDER_CREATED: EventKey<OrderCreated> = EventKey::new("order.created");
/// EventEmitter::new().emit(ORDER_CREATED, OrderCreated);
/// ```
pub struct EventKey<E> {
    name: &'static str,
    event: PhantomData<fn() -> E>,
}

impl<E> EventKey<E> {
    /// Names an event. Corresponds to a constant with the name of an event in NestJS.
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            event: PhantomData,
        }
    }
}

impl<E> Clone for EventKey<E> {
    /// Copies the key, whatever `E` is.
    fn clone(&self) -> Self {
        *self
    }
}

impl<E> Copy for EventKey<E> {}

impl<E> fmt::Debug for EventKey<E> {
    /// Writes the name.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("EventKey").field(&self.name).finish()
    }
}

impl<E> sealed::Name for EventKey<E> {}

impl<E> ListenerName for EventKey<E> {
    /// Returns the name given to `new`.
    fn name(&self) -> &str {
        self.name
    }
}

impl<E> EventName<E> for EventKey<E> {}

impl sealed::Name for &str {}

impl ListenerName for &str {
    /// Returns the text itself.
    fn name(&self) -> &str {
        self
    }
}

impl<E> EventName<E> for &str {}

/// Returns what is wrong with the name of a listener, if anything.
pub(crate) fn mistake(name: &str) -> Option<&'static str> {
    if name.is_empty() {
        Some("the name of the event is empty")
    } else if name.split('.').any(str::is_empty) {
        Some("the name of the event has an empty part")
    } else {
        None
    }
}

/// Tells whether an emitted name is one that `pattern` waits for (EV-4): the parts are separated by `.`, `*` stands
/// for one part and `**` for any number of them, also none.
pub(crate) fn matches(pattern: &str, name: &str) -> bool {
    if !pattern.contains('*') {
        return pattern == name;
    }
    let parts: Vec<&str> = name.split('.').collect();
    // `reachable[n]`: the parts of the pattern read so far can stand for the first `n` parts of the name.
    let mut reachable = vec![false; parts.len() + 1];
    if let Some(first) = reachable.first_mut() {
        *first = true;
    }
    for wanted in pattern.split('.') {
        if wanted == "**" {
            let mut seen = false;
            for slot in &mut reachable {
                seen |= *slot;
                *slot = seen;
            }
        } else {
            let before = std::iter::once(None).chain(parts.iter().map(Some));
            let mut previous = false;
            for (slot, part) in reachable.iter_mut().zip(before) {
                let fits = part.is_some_and(|part| wanted == "*" || wanted == *part);
                let next = previous && fits;
                previous = std::mem::replace(slot, next);
            }
        }
    }
    reachable.last() == Some(&true)
}
