//! The registry of listeners and the tasks that run them (`EventEmitter2`).

use std::{
    cell::Cell,
    fmt,
    panic::{self, AssertUnwindSafe},
    pin::pin,
    sync::{
        Arc, PoisonError, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use pravel::{BoxFuture, OnApplicationShutdown, Result, ShutdownSignal};
use tokio::{runtime::Handle, sync::Notify, task::JoinHandle};

use crate::{
    listener::{AnyEvent, Listener},
    name::{EventName, matches},
};

/// How long the shutdown of an application waits for running listeners (EV-8).
const DRAIN_LIMIT: Duration = Duration::from_secs(10);

/// How many first polls may be inside one another on a thread. Beyond it a listener gets its task before its first
/// poll, so that a chain of listeners that call `emit_async` cannot overflow the stack.
const MAX_NESTED: usize = 16;

thread_local! {
    /// How many first polls are inside one another on this thread.
    static NESTED: Cell<usize> = const { Cell::new(0) };
}

/// One call of one listener. It is counted as running until it ends or is dropped.
type Call = BoxFuture<'static, ()>;

/// Tells listeners in the same process about events (`EventEmitter2`).
///
/// Listeners are started in no defined order. Each is first polled by one step that all listeners of an event share:
/// one that finishes there needs no task, and one that waits moves to a task of its own, so that listeners that wait
/// do not hold each other up. A listener that blocks its thread, or computes for long, before its first `await`
/// therefore delays the other listeners of that event, and with `emit_async` the caller, as in NestJS.
///
/// An error or a panic of one is logged and reaches neither the emitter nor the other listeners. Guards,
/// interceptors, pipes and filters do not run.
pub struct EventEmitter {
    listeners: RwLock<Vec<Arc<Listener>>>,
    count: Arc<Count>,
    /// The runtime the emitter was created on, so that `emit` works from other threads too.
    runtime: Option<Handle>,
}

/// How many listeners are running, and the signal that none is.
#[derive(Default)]
struct Count {
    running: AtomicUsize,
    idle: Notify,
}

/// Takes one running listener from the count when dropped, also when its task is dropped before it ends.
struct Running(Arc<Count>);

impl Drop for Running {
    /// Takes one from the count, and wakes those who wait for none.
    fn drop(&mut self) {
        if self.0.running.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

/// Marks a step of first polls on this thread for as long as it exists.
struct Nested(usize);

impl Nested {
    /// Enters one more level, or returns `None` when there are [`MAX_NESTED`] already.
    fn enter() -> Option<Self> {
        let depth = NESTED.get();
        (depth < MAX_NESTED).then(|| {
            NESTED.set(depth + 1);
            Self(depth)
        })
    }
}

impl Drop for Nested {
    /// Returns to the level before.
    fn drop(&mut self) {
        NESTED.set(self.0);
    }
}

impl EventEmitter {
    /// Creates an emitter without listeners (`new EventEmitter2()`). Listeners run on the Tokio runtime of the
    /// caller, if there is one, and otherwise on that of whoever emits.
    pub fn new() -> Self {
        Self {
            listeners: RwLock::default(),
            count: Arc::default(),
            runtime: Handle::try_current().ok(),
        }
    }

    /// Starts every listener of the event and returns at once (`emit`), before any of them ran. Returns whether
    /// there was one.
    pub fn emit<E: Send + Sync + 'static, N: EventName<E>>(&self, name: N, event: E) -> bool {
        let Some((runtime, calls)) = self.calls(name.name(), event) else {
            return false;
        };
        match <[Call; 1]>::try_from(calls) {
            // A single listener needs no step before its task.
            Ok([only]) => {
                runtime.spawn(only);
            }
            Err(calls) => {
                let handle = runtime.clone();
                runtime.spawn(async move {
                    start(&handle, calls);
                });
            }
        }
        true
    }

    /// Starts every listener of the event and waits until all are done (`emitAsync`). Returns whether there was
    /// one. Errors of listeners are logged, not returned.
    ///
    /// Every listener is polled once by the caller before the first `await`. Dropping the future after it was
    /// polled does not stop the listeners.
    pub async fn emit_async<E: Send + Sync + 'static, N: EventName<E>>(
        &self,
        name: N,
        event: E,
    ) -> bool {
        let Some((runtime, calls)) = self.calls(name.name(), event) else {
            return false;
        };
        let tasks = {
            // The caller may be outside the runtime of the emitter, which the listeners expect.
            let _entered = runtime.enter();
            start(&runtime, calls)
        };
        for task in tasks {
            // A call catches the panic of its listener, so a task only fails when the runtime ends.
            if let Err(error) = task.await {
                tracing::error!("a listener was stopped before it finished: {error}");
            }
        }
        true
    }

    /// Adds a listener by hand (`on`). It stays until the application stops.
    pub fn add(&self, listener: impl Into<Arc<Listener>>) {
        self.listeners
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .push(listener.into());
    }

    /// Returns the listeners of `event` that take its payload. Logs those that would take another type (EV-5).
    fn listeners_of(&self, event: &AnyEvent) -> Vec<Arc<Listener>> {
        let listeners = self
            .listeners
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let mut found = Vec::new();
        for listener in listeners.iter() {
            if !matches(&listener.pattern, event.name()) {
                continue;
            }
            if listener.takes(event) {
                found.push(listener.clone());
            } else if let Some((_, expected)) = listener.expects {
                tracing::error!(
                    "listener `{}` of event `{}` takes `{expected}`, but `{}` was emitted: it is skipped",
                    listener.handler,
                    event.name(),
                    event.type_name(),
                );
            }
        }
        found
    }

    /// Makes one call for each listener of the event and counts them all as running. Returns `None` when there is
    /// no listener, and, with an error in the log, when there is no runtime (EV-9).
    fn calls<E: Send + Sync + 'static>(
        &self,
        name: &str,
        payload: E,
    ) -> Option<(Handle, Vec<Call>)> {
        let event = AnyEvent::new(name, payload);
        let listeners = self.listeners_of(&event);
        if listeners.is_empty() {
            return None;
        }
        let Some(runtime) = self.runtime.clone().or_else(|| Handle::try_current().ok()) else {
            tracing::error!(
                "event `{name}` is lost: there is no Tokio runtime to run its listeners"
            );
            return None;
        };
        self.count
            .running
            .fetch_add(listeners.len(), Ordering::AcqRel);
        let calls = listeners
            .into_iter()
            .map(|listener| -> Call {
                let running = Running(self.count.clone());
                let event = event.clone();
                Box::pin(async move {
                    let _running = running;
                    run(&listener, event).await;
                })
            })
            .collect();
        Some((runtime, calls))
    }
}

/// Polls every call once, on this thread. Those that are not done then move to tasks of their own on `runtime`,
/// which are returned.
fn start(runtime: &Handle, calls: Vec<Call>) -> Vec<JoinHandle<()>> {
    let nested = Nested::enter();
    // The task of a call that is not done polls it again, and so registers its own waker.
    let mut context = Context::from_waker(Waker::noop());
    let mut tasks = Vec::new();
    for mut call in calls {
        if nested.is_none() || call.as_mut().poll(&mut context).is_pending() {
            tasks.push(runtime.spawn(call));
        }
    }
    tasks
}

/// Runs one listener and logs its error or panic (EV-3).
async fn run(listener: &Listener, event: AnyEvent) {
    let name = event.shared_name();
    let handler = listener.handler;
    // The call is inside the future, so that a panic before the first await is caught too.
    let mut call = pin!(async { (listener.run)(event).await });
    let outcome = std::future::poll_fn(|context| {
        match panic::catch_unwind(AssertUnwindSafe(|| call.as_mut().poll(context))) {
            Ok(poll) => poll.map(Some),
            Err(_) => Poll::Ready(None),
        }
    })
    .await;
    match outcome {
        Some(Ok(())) => {}
        Some(Err(error)) => {
            tracing::error!("listener `{handler}` of event `{name}` failed: {error}");
        }
        None => tracing::error!("listener `{handler}` of event `{name}` panicked"),
    }
}

impl Default for EventEmitter {
    /// Same as [`EventEmitter::new`].
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for EventEmitter {
    /// Writes the listeners and how many of them are running.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let listeners = self
            .listeners
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        f.debug_struct("EventEmitter")
            .field("listeners", &*listeners)
            .field("running", &self.count.running.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

impl OnApplicationShutdown for EventEmitter {
    /// Waits for the running listeners, at most ten seconds, then removes all listeners, which frees the classes
    /// they hold (EV-8).
    async fn on_application_shutdown(&self, _signal: Option<ShutdownSignal>) -> Result<()> {
        let idle = async {
            loop {
                // Made before the count is read, so that an end in between is not missed.
                let ended = self.count.idle.notified();
                if self.count.running.load(Ordering::Acquire) == 0 {
                    break;
                }
                ended.await;
            }
        };
        if tokio::time::timeout(DRAIN_LIMIT, idle).await.is_err() {
            tracing::warn!(
                "{} listeners did not finish within 10 seconds of the shutdown",
                self.count.running.load(Ordering::Acquire)
            );
        }
        // Dropped outside the lock: a listener may hold the last reference to a class.
        let removed = std::mem::take(
            &mut *self
                .listeners
                .write()
                .unwrap_or_else(PoisonError::into_inner),
        );
        drop(removed);
        Ok(())
    }
}
