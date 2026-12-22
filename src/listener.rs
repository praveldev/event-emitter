//! Listeners: what `#[on_event]` declares (`@OnEvent`).

use std::{
    any::{Any, TypeId},
    fmt,
    sync::Arc,
};

use pravel::{BoxFuture, Discovered, Outcome, Result};

use crate::name::{EventName, ListenerName};

/// Any event, for a listener that takes payloads of several types, such as one for `order.*`. NestJS has no
/// counterpart: a listener there gets whatever was emitted.
#[derive(Clone)]
pub struct AnyEvent {
    name: Arc<str>,
    payload: Arc<dyn Any + Send + Sync>,
    type_name: &'static str,
}

impl AnyEvent {
    /// Wraps a payload that is emitted under `name`.
    pub(crate) fn new<E: Send + Sync + 'static>(name: &str, payload: E) -> Self {
        Self {
            name: name.into(),
            payload: Arc::new(payload),
            type_name: std::any::type_name::<E>(),
        }
    }

    /// Returns the name that was emitted. Corresponds to `this.event` of `eventemitter2`.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the name without copying its text, for logs that outlive the event.
    pub(crate) fn shared_name(&self) -> Arc<str> {
        self.name.clone()
    }

    /// Returns the payload when it is an `E`. Corresponds to an `instanceof` check on the payload in NestJS.
    pub fn payload<E: 'static>(&self) -> Option<&E> {
        self.payload.downcast_ref()
    }

    /// Returns the name of the type of the payload, for logs.
    pub(crate) fn type_name(&self) -> &'static str {
        self.type_name
    }
}

impl fmt::Debug for AnyEvent {
    /// Writes the name and the type, never the payload, which may hold secrets.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AnyEvent")
            .field("name", &self.name)
            .field("type", &self.type_name)
            .finish_non_exhaustive()
    }
}

/// The function of a listener, with the types of its event erased.
type Run = Box<dyn Fn(AnyEvent) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// A listener: the events it is for, and what it does with them (a method with `@OnEvent`).
pub struct Listener {
    pub(crate) pattern: String,
    pub(crate) handler: &'static str,
    /// Identity and name of the payload it takes, or `None` when it hears every payload.
    pub(crate) expects: Option<(TypeId, &'static str)>,
    pub(crate) run: Run,
}

impl Listener {
    /// Tells whether the payload of `event` is one that the function takes (EV-5).
    pub(crate) fn takes(&self, event: &AnyEvent) -> bool {
        self.expects
            .is_none_or(|(id, _)| event.payload.as_ref().type_id() == id)
    }
}

impl fmt::Debug for Listener {
    /// Writes the pattern and the handler.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Listener")
            .field("pattern", &self.pattern)
            .field("handler", &self.handler)
            .finish_non_exhaustive()
    }
}

/// Starts the declaration of a listener for the events that match `name` (`@OnEvent(name)`).
///
/// `name` is split at `.`; `*` stands for one part and `**` for any number of parts.
pub fn on_event<N: ListenerName>(name: N) -> OnEvent<N> {
    OnEvent { name }
}

/// A declared listener that has no function yet (`@OnEvent(name)` before its method).
#[must_use = "a listener needs a function: call `bind` or `listener`"]
#[derive(Debug)]
pub struct OnEvent<N> {
    name: N,
}

impl<N: ListenerName> OnEvent<N> {
    /// Offers the listener to `EventEmitterModule`. `handler` names it in logs, as in
    /// `OrderCreatedListener::handle`. `#[injectable]` writes this call, as NestJS finds `@OnEvent` methods.
    pub fn bind<A, H: ListenerFn<N, A>>(
        self,
        found: &mut Discovered,
        handler: &'static str,
        run: H,
    ) {
        found.add(self.listener(handler, run));
    }

    /// Creates the listener, for [`EventEmitter::add`](crate::EventEmitter::add). Corresponds to the function given
    /// to `eventEmitter.on` in NestJS.
    pub fn listener<A, H: ListenerFn<N, A>>(self, handler: &'static str, run: H) -> Listener {
        run.into_listener(self.name.name().to_owned(), handler)
    }
}

/// Prevents implementing [`ListenerFn`] outside this crate.
mod sealed {
    /// Marker of the functions that can listen; `A` tells the implementations apart.
    pub trait Sealed<A> {}
}

/// A function that listens to an event named by an `N` (the method under `@OnEvent`). Sealed.
///
/// Implemented for `Fn() -> Fut`, which hears every payload, and for `Fn(E) -> Fut`, where `N` names events of
/// type `E` and `E` is `Clone`. The future returns `()` or a `Result`.
#[diagnostic::on_unimplemented(
    message = "this method cannot listen to an event",
    label = "not a listener",
    note = "it takes the event, or nothing, and returns `()` or a `Result`. The event is `Clone`",
    note = "with an `EventKey<T>` as the name, the event is a `T`"
)]
pub trait ListenerFn<N, A>: sealed::Sealed<A> {
    /// Turns the function into a listener of `pattern`.
    #[doc(hidden)]
    fn into_listener(self, pattern: String, handler: &'static str) -> Listener;
}

impl<F: Fn() -> Fut, Fut> sealed::Sealed<()> for F {}

impl<N, F, Fut> ListenerFn<N, ()> for F
where
    N: ListenerName,
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output: Outcome> + Send + 'static,
{
    /// Ignores the payload.
    fn into_listener(self, pattern: String, handler: &'static str) -> Listener {
        Listener {
            pattern,
            handler,
            expects: None,
            run: Box::new(move |_| {
                let done = self();
                Box::pin(async move { done.await.into_outcome() })
            }),
        }
    }
}

impl<F: Fn(E) -> Fut, E, Fut> sealed::Sealed<(E,)> for F {}

impl<N, E, F, Fut> ListenerFn<N, (E,)> for F
where
    N: EventName<E>,
    E: Clone + Send + Sync + 'static,
    F: Fn(E) -> Fut + Send + Sync + 'static,
    Fut: Future<Output: Outcome> + Send + 'static,
{
    /// Gives each call its own clone of the payload, or of the whole event when `E` is [`AnyEvent`].
    fn into_listener(self, pattern: String, handler: &'static str) -> Listener {
        let takes_any = TypeId::of::<E>() == TypeId::of::<AnyEvent>();
        Listener {
            pattern,
            handler,
            expects: (!takes_any).then(|| (TypeId::of::<E>(), std::any::type_name::<E>())),
            run: Box::new(move |event| {
                let whole: &dyn Any = &event;
                let own = whole.downcast_ref::<E>().or_else(|| event.payload());
                // `Listener::takes` was asked first, so there is always a value.
                let done = own.cloned().map(&self);
                Box::pin(async move {
                    match done {
                        Some(done) => done.await.into_outcome(),
                        None => Ok(()),
                    }
                })
            }),
        }
    }
}
