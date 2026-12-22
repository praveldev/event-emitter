//! EV: events, listeners and the module.

// Clippy allows `unwrap` in test functions only.
#![allow(clippy::unwrap_used)]

use std::{
    cell::RefCell,
    io,
    pin::pin,
    sync::{Arc, Mutex, Once},
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};

use pravel::{Discoverable, Discovered, OnApplicationShutdown, OnModuleInit, prelude::*};
use pravel_event_emitter::{
    AnyEvent, EventEmitter, EventEmitterModule, EventKey, Listener, on_event,
};
use pravel_schedule::{ScheduleModule, interval};
use pravel_testing::Test;
use tokio::sync::{Notify, mpsc};

thread_local! {
    /// The log of the current test. Every runtime here runs its tasks on the thread of the test.
    static LOG: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Writes log lines into [`LOG`].
struct Sink;

impl io::Write for Sink {
    /// Appends to the log of this thread.
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        LOG.with_borrow_mut(|log| log.extend_from_slice(bytes));
        Ok(bytes.len())
    }

    /// Does nothing.
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Starts to capture what this thread logs. One subscriber for the whole process, so that no test disables the
/// call sites of another.
fn capture() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let subscriber = tracing_subscriber::fmt().with_writer(|| Sink).finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
    LOG.take();
}

/// Returns what was logged since [`capture`].
fn logged() -> String {
    String::from_utf8(LOG.take()).unwrap()
}

/// What the listeners were told.
#[derive(Default)]
struct Journal(Mutex<Vec<String>>);

impl Journal {
    /// Appends a line.
    fn note(&self, line: impl Into<String>) {
        self.0.lock().unwrap().push(line.into());
    }

    /// Returns the lines in alphabetical order, as the order of listeners is not defined.
    fn take(&self) -> Vec<String> {
        let mut lines = std::mem::take(&mut *self.0.lock().unwrap());
        lines.sort();
        lines
    }
}

/// An event.
#[derive(Clone)]
struct OrderCreated {
    order_id: i64,
}

/// Another event.
#[derive(Clone)]
struct OrderPaid;

/// The name of an event with its type.
const PAID: EventKey<OrderPaid> = EventKey::new("order.paid");

/// Returns a listener that writes `line` into the journal.
fn noting(journal: &Arc<Journal>, pattern: &str, line: &'static str) -> Listener {
    let journal = journal.clone();
    on_event(pattern).listener(line, move || {
        journal.note(line);
        async {}
    })
}

/// A listener that waits until the test lets it go, and tells when it has ended.
fn waiting() -> (Listener, Arc<Notify>, mpsc::UnboundedReceiver<()>) {
    let release = Arc::new(Notify::new());
    let (ended, ends) = mpsc::unbounded_channel();
    let wait = release.clone();
    let listener = on_event("slow").listener("waits", move || {
        let (wait, ended) = (wait.clone(), ended.clone());
        async move {
            wait.notified().await;
            let _ = ended.send(());
        }
    });
    (listener, release, ends)
}

/// Lets every task that is ready run.
async fn settle() {
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
}

/// EV-1, EV-2: `emit` returns before the listener ends, `emit_async` after it.
#[tokio::test]
async fn ev_1_2_emit_returns_and_emit_async_waits() {
    let events = Arc::new(EventEmitter::new());
    let (listener, release, mut ends) = waiting();
    events.add(listener);

    assert!(events.emit("slow", ()));
    settle().await;
    assert!(ends.try_recv().is_err());
    release.notify_one();
    ends.recv().await.unwrap();

    let emitter = events.clone();
    let done = tokio::spawn(async move { emitter.emit_async("slow", ()).await });
    settle().await;
    assert!(!done.is_finished());
    release.notify_one();
    assert!(done.await.unwrap());
    assert!(ends.try_recv().is_ok());
    assert!(!events.emit_async("nobody", ()).await);
}

/// EV-2: dropping the future of `emit_async` does not stop the listeners, ready or waiting.
#[tokio::test]
async fn ev_2_a_dropped_emit_async_lets_listeners_finish() {
    let journal = Arc::new(Journal::default());
    let events = EventEmitter::new();
    let (first, release_first, mut first_ends) = waiting();
    let (second, release_second, mut second_ends) = waiting();
    events.add(first);
    events.add(second);
    events.add(noting(&journal, "slow", "ready"));
    tokio::select! {
        biased;
        _ = events.emit_async("slow", ()) => unreachable!("the listeners were not released"),
        () = settle() => {}
    }
    assert_eq!(journal.take(), ["ready"]);
    release_first.notify_one();
    release_second.notify_one();
    first_ends.recv().await.unwrap();
    second_ends.recv().await.unwrap();
}

/// EV-1: `emit` starts no listener itself; those that are ready and those that wait then all run.
#[tokio::test]
async fn ev_1_emit_runs_ready_and_waiting_listeners() {
    let journal = Arc::new(Journal::default());
    let events = EventEmitter::new();
    let (first, release_first, mut first_ends) = waiting();
    let (second, release_second, mut second_ends) = waiting();
    events.add(first);
    events.add(noting(&journal, "slow", "ready one"));
    events.add(second);
    events.add(noting(&journal, "slow", "ready two"));

    assert!(events.emit("slow", ()));
    assert_eq!(journal.take(), Vec::<String>::new());
    settle().await;
    assert_eq!(journal.take(), ["ready one", "ready two"]);
    assert!(format!("{events:?}").contains("running: 2"));

    // The one that was registered later ends while the earlier one still waits.
    release_second.notify_one();
    second_ends.recv().await.unwrap();
    assert!(first_ends.try_recv().is_err());
    release_first.notify_one();
    first_ends.recv().await.unwrap();
    settle().await;
    assert!(format!("{events:?}").contains("running: 0"));
}

/// EV-1, EV-2: a listener that is ready runs in the task of the caller of `emit_async`, one that waits moves to a task
/// of its own and holds no other one up.
#[tokio::test]
async fn ev_2_only_a_listener_that_waits_gets_a_task() {
    let events = Arc::new(EventEmitter::new());
    let (seen, mut tasks) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let (wait, waited) = (release.clone(), seen.clone());
    events.add(on_event("x").listener("waits", move || {
        let (wait, seen) = (wait.clone(), waited.clone());
        async move {
            let _ = seen.send(("before", tokio::task::id()));
            wait.notified().await;
            let _ = seen.send(("after", tokio::task::id()));
        }
    }));
    events.add(on_event("x").listener("ready", move || {
        let seen = seen.clone();
        async move {
            let _ = seen.send(("ready", tokio::task::id()));
        }
    }));

    let emitter = events.clone();
    let caller = tokio::spawn(async move { emitter.emit_async("x", ()).await });
    let id = caller.id();
    assert_eq!(tasks.recv().await.unwrap(), ("before", id));
    assert_eq!(tasks.recv().await.unwrap(), ("ready", id));
    settle().await;
    assert!(!caller.is_finished());
    release.notify_one();
    let (step, task) = tasks.recv().await.unwrap();
    assert_eq!(step, "after");
    assert_ne!(task, id);
    assert!(caller.await.unwrap());
}

/// EV-2, EV-3: a panic after the listener has waited is logged and reaches neither the emitter nor the others.
#[tokio::test]
async fn ev_3_a_panic_at_a_later_poll_is_logged() {
    capture();
    let journal = Arc::new(Journal::default());
    let events = EventEmitter::new();
    events.add(on_event("x").listener("Mail::panics_late", || async {
        tokio::task::yield_now().await;
        std::hint::black_box(None::<()>).unwrap()
    }));
    events.add(noting(&journal, "x", "succeeds"));

    assert!(events.emit_async("x", ()).await);
    assert!(events.emit("x", ()));
    settle().await;
    assert_eq!(journal.take(), ["succeeds", "succeeds"]);
    let log = logged();
    assert_eq!(
        log.matches("listener `Mail::panics_late` of event `x` panicked")
            .count(),
        2,
        "{log}"
    );
    assert!(format!("{events:?}").contains("running: 0"));
}

/// Wakes the thread that runs [`run_without_tokio`].
struct Unpark(std::thread::Thread);

impl Wake for Unpark {
    /// Unparks the thread.
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Runs a future on this thread, which belongs to no Tokio runtime.
fn run_without_tokio<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        std::thread::park();
    }
}

/// EV-9: the first poll of `emit_async` from outside the runtime is inside the runtime of the emitter.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn ev_9_emit_async_from_a_plain_thread() {
    let events = Arc::new(EventEmitter::new());
    let (ran, mut runs) = mpsc::unbounded_channel();
    events.add(on_event("x").listener("spawns", move || {
        let ran = ran.clone();
        async move {
            // Panics outside a runtime.
            let inner = tokio::spawn(async move { ran.send(()) });
            let _ = inner.await;
        }
    }));
    let emitter = events.clone();
    let caller = std::thread::spawn(move || run_without_tokio(emitter.emit_async("x", ())));
    runs.recv().await.unwrap();
    assert!(caller.join().unwrap());
}

/// EV-2: a long chain of listeners that emit and wait does not overflow the stack.
#[tokio::test]
async fn ev_2_a_long_chain_of_emit_async() {
    let events = Arc::new(EventEmitter::new());
    let emitter = events.clone();
    let (reached, mut ends) = mpsc::unbounded_channel();
    events.add(on_event("chain").listener("chain", move |left: u32| {
        let (emitter, reached) = (emitter.clone(), reached.clone());
        async move {
            if left == 0 {
                let _ = reached.send(());
            } else {
                emitter.emit_async("chain", left - 1).await;
            }
        }
    }));
    assert!(events.emit_async("chain", 10_000_u32).await);
    ends.try_recv().unwrap();
}

/// EV-3: an error and a panic are logged with the event and the handler, and the others run.
#[tokio::test]
async fn ev_3_errors_and_panics_are_logged() {
    capture();
    let journal = Arc::new(Journal::default());
    let events = EventEmitter::new();
    events.add(on_event("x").listener("Mail::fails", || async {
        Err::<(), _>(NotFoundException::new("no such order"))
    }));
    events.add(on_event("x").listener("Mail::panics", || async {
        std::hint::black_box(None::<()>).unwrap()
    }));
    events.add(
        on_event("x").listener("Mail::panics_early", || -> std::future::Ready<()> {
            panic!("broken before the future")
        }),
    );
    events.add(noting(&journal, "x", "succeeds"));

    assert!(events.emit_async("x", ()).await);
    assert_eq!(journal.take(), ["succeeds"]);
    let log = logged();
    assert!(
        log.contains("listener `Mail::fails` of event `x` failed: no such order"),
        "{log}"
    );
    assert!(log.contains("listener `Mail::panics` of event `x` panicked"));
    assert!(log.contains("listener `Mail::panics_early` of event `x` panicked"));
    assert!(log.contains("ERROR"));
}

/// EV-4: `*` stands for one part, `**` for any number; in an emitted name `*` has no meaning.
#[tokio::test]
async fn ev_4_patterns() {
    for (pattern, name, heard) in [
        ("order.created", "order.created", true),
        ("order.created", "order.paid", false),
        ("order.created", "order", false),
        ("order.*", "order.created", true),
        ("order.*", "order", false),
        ("order.*", "order.item.added", false),
        ("*.created", "order.created", true),
        ("*", "order", true),
        ("**", "order.item.added", true),
        ("**.added", "added", true),
        ("**.added", "order.item.added", true),
        ("**.added", "order.item.removed", false),
        ("order.**.added", "order.added", true),
        ("order.**.added", "order.item.line.added", true),
        ("order.**.added", "cart.item.added", false),
        ("order.**", "order", true),
        ("order.**", "order.item.added", true),
        ("order.**", "orders.item", false),
        ("**.item.**", "order.item", true),
        ("order.created", "order.*", false),
        ("order.cre*", "order.created", false),
    ] {
        let events = EventEmitter::new();
        events.add(on_event(pattern).listener("any", || async {}));
        assert_eq!(events.emit(name, ()), heard, "{pattern} and {name}");
    }
}

/// EV-5: a listener gets only its type; one with `AnyEvent` or nothing hears all.
#[tokio::test]
async fn ev_5_payload_types() {
    capture();
    let journal = Arc::new(Journal::default());
    let events = EventEmitter::new();
    let sink = journal.clone();
    events.add(
        on_event("order.*").listener("Audit::created", move |event: OrderCreated| {
            sink.note(format!("created {}", event.order_id));
            async {}
        }),
    );
    assert!(
        events
            .emit_async("order.x", OrderCreated { order_id: 7 })
            .await
    );
    assert_eq!(journal.take(), ["created 7"]);
    assert_eq!(logged(), "");

    assert!(!events.emit_async("order.x", OrderPaid).await);
    let log = logged();
    assert!(
        log.contains("listener `Audit::created` of event `order.x` takes")
            && log.contains("OrderCreated`")
            && log.contains("OrderPaid` was emitted"),
        "{log}"
    );

    let sink = journal.clone();
    events.add(on_event("order.*").listener("any", move |event: AnyEvent| {
        let id = event.payload::<OrderCreated>().map(|order| order.order_id);
        sink.note(format!(
            "{} {id:?} {}",
            event.name(),
            event.payload::<u8>().is_some()
        ));
        async {}
    }));
    events.add(noting(&journal, "order.*", "nothing"));
    assert!(events.emit_async("order.x", OrderPaid).await);
    assert_eq!(journal.take(), ["nothing", "order.x None false"]);
    assert!(
        events
            .emit_async("order.y", OrderCreated { order_id: 8 })
            .await
    );
    assert_eq!(
        journal.take(),
        ["created 8", "nothing", "order.y Some(8) false"]
    );
}

/// EV-5: an `EventKey` names the event on both sides.
#[tokio::test]
async fn ev_5_event_keys() {
    let journal = Arc::new(Journal::default());
    let events = EventEmitter::new();
    let sink = journal.clone();
    events.add(on_event(PAID).listener("paid", move |_: OrderPaid| {
        sink.note("paid");
        async {}
    }));
    assert!(events.emit_async(PAID, OrderPaid).await);
    assert!(events.emit_async("order.paid", OrderPaid).await);
    assert_eq!(journal.take(), ["paid", "paid"]);
}

/// EV-8: the shutdown waits for running listeners and then removes all of them.
#[tokio::test]
async fn ev_8_shutdown_waits_and_removes() {
    let events = Arc::new(EventEmitter::new());
    let (listener, release, mut ends) = waiting();
    events.add(listener);
    events.add(on_event("slow").listener("ready", || async {}));
    assert!(events.emit("slow", ()));

    let emitter = events.clone();
    let closing = tokio::spawn(async move { emitter.on_application_shutdown(None).await });
    settle().await;
    assert!(!closing.is_finished());
    release.notify_one();
    closing.await.unwrap().unwrap();
    assert!(ends.try_recv().is_ok());
    assert!(!events.emit("slow", ()));
}

/// EV-8: a listener that never ends delays the shutdown by 10 seconds and no more.
#[tokio::test(start_paused = true)]
async fn ev_8_shutdown_gives_up_after_ten_seconds() {
    capture();
    let events = EventEmitter::new();
    let (listener, _release, _ends) = waiting();
    events.add(listener);
    events.add(on_event("slow").listener("ready", || async {}));
    assert!(events.emit("slow", ()));
    let started = tokio::time::Instant::now();
    events.on_application_shutdown(None).await.unwrap();
    assert_eq!(started.elapsed(), Duration::from_secs(10));
    assert!(logged().contains("1 listeners did not finish within 10 seconds"));
    assert!(!events.emit("slow", ()));
}

/// EV-9: a thread outside the runtime can emit, because the emitter keeps its handle.
#[tokio::test]
async fn ev_9_emit_from_a_plain_thread() {
    let events = Arc::new(EventEmitter::new());
    let (ran, mut runs) = mpsc::unbounded_channel();
    events.add(on_event("x").listener("x", move || {
        let ran = ran.clone();
        async move { ran.send(()) }
    }));
    let emitter = events.clone();
    let heard = std::thread::spawn(move || emitter.emit("x", ())).join();
    assert!(heard.unwrap());
    runs.recv().await.unwrap();
}

/// EV-9: without any runtime the event is lost, with an error and without a panic.
#[test]
fn ev_9_without_a_runtime() {
    capture();
    let events = EventEmitter::new();
    events.add(on_event("x").listener("x", || async {}));
    assert!(!events.emit("x", ()));
    assert!(logged().contains("event `x` is lost: there is no Tokio runtime"));
    assert!(!events.emit("nobody", ()));
}

/// The journal of an application.
#[injectable]
impl Notes {
    /// Creates an empty journal.
    fn new() -> Self {
        Self {
            journal: Arc::new(Journal::default()),
        }
    }
}

/// Holds the journal.
pub struct Notes {
    journal: Arc<Journal>,
}

/// Emits events, also from its own init hook.
#[injectable]
struct Orders {
    events: Arc<EventEmitter>,
}

impl OnModuleInit for Orders {
    /// EV-6: emits before the application is initialized.
    async fn on_module_init(&self) -> Result<()> {
        self.events
            .emit_async("order.created", OrderCreated { order_id: 1 })
            .await;
        Ok(())
    }
}

/// A class with listeners of every form, and a job.
#[injectable]
impl OrderListener {
    /// Takes what the class uses.
    fn constructor(notes: Notes);

    /// Notes the event.
    #[on_event("order.created")]
    async fn handle(event: OrderCreated) -> Result<()> {
        self.notes
            .journal
            .note(format!("handle {}", event.order_id));
        Ok(())
    }

    /// Notes a big order.
    #[on_event("order.big")]
    fn big(event: Arc<OrderCreated>) {
        self.notes.journal.note(format!("big {}", event.order_id));
    }

    /// Notes that money moved.
    #[on_event("order.paid")]
    #[on_event("order.refunded")]
    async fn money() {
        self.notes.journal.note("money");
    }

    /// Notes the payment.
    #[on_event(PAID)]
    fn paid(event: OrderPaid) {
        let _: OrderPaid = event;
        self.notes.journal.note("paid");
    }

    /// Does nothing; the interval is what is declared.
    #[interval(60_000)]
    fn tick() {}
}

/// Imports the emitter, as a module that emits does.
#[module(
    imports = [EventEmitterModule, ScheduleModule],
    providers = [Notes, Orders, OrderListener],
    exports = [Notes, Orders],
)]
struct AppModule;

/// EV-6, DM: listeners of a `#[module]` are in place before the first hook, in every form of the spec.
#[tokio::test]
async fn ev_6_listeners_of_classes() {
    capture();
    let mut app = Factory::create_application_context::<AppModule>()
        .await
        .unwrap();
    let journal = app.get::<Notes>().journal.clone();
    assert_eq!(journal.take(), ["handle 1"]);

    let events = app.get::<Orders>().events.clone();
    let big = Arc::new(OrderCreated { order_id: 2 });
    assert!(events.emit_async("order.big", big).await);
    assert!(events.emit_async("order.paid", OrderPaid).await);
    assert!(events.emit_async("order.refunded", OrderPaid).await);
    assert_eq!(journal.take(), ["big 2", "money", "money", "paid"]);
    assert!(!logged().contains("no module collects them"));

    app.close().await.unwrap();
    assert!(!events.emit("order.paid", OrderPaid));
}

/// The macro-free form of a listener class.
struct Audit {
    journal: Arc<Journal>,
}

impl Discoverable for Audit {
    /// Offers the listener.
    fn discover(self: &Arc<Self>, found: &mut Discovered) {
        let this = self.clone();
        on_event("order.created").bind(found, "Audit::handle", move |event: OrderCreated| {
            let this = this.clone();
            async move {
                this.journal.note(format!("audit {}", event.order_id));
            }
        });
    }
}

/// Lists the macro-free listener; it does not import the emitter (EV-7).
struct AuditModule {
    audit: Arc<Audit>,
}

impl Module for AuditModule {
    type Imports = ();

    /// Creates the listener.
    async fn create((): ()) -> Result<Self> {
        let journal = Arc::new(Journal::default());
        Ok(Self {
            audit: Arc::new(Audit { journal }),
        })
    }

    /// Offers the listener by hand.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.discover(&self.audit);
    }
}

impl Export<Audit> for AuditModule {
    /// Returns the listener.
    fn export(&self) -> Arc<Audit> {
        self.audit.clone()
    }
}

/// A root that imports the listener and the emitter next to each other.
struct BothModule {
    audit: Arc<Audit>,
    events: Arc<EventEmitter>,
}

impl Module for BothModule {
    type Imports = (Arc<AuditModule>, Arc<EventEmitterModule>);

    /// Takes what the imports export.
    async fn create((audit, emitter): Self::Imports) -> Result<Self> {
        Ok(Self {
            audit: audit.get(),
            events: emitter.get(),
        })
    }
}

impl Export<Audit> for BothModule {
    /// Returns the listener.
    fn export(&self) -> Arc<Audit> {
        self.audit.clone()
    }
}

impl Export<EventEmitter> for BothModule {
    /// Returns the emitter.
    fn export(&self) -> Arc<EventEmitter> {
        self.events.clone()
    }
}

/// EV-7: the module of a listener need not import the emitter, when another one does.
#[tokio::test]
async fn ev_7_the_emitter_may_be_imported_elsewhere() {
    let app = Factory::create_application_context::<BothModule>()
        .await
        .unwrap();
    let events = app.get::<EventEmitter>();
    assert!(
        events
            .emit_async("order.created", OrderCreated { order_id: 3 })
            .await
    );
    assert_eq!(app.get::<Audit>().journal.take(), ["audit 3"]);
}

/// EV-7: when no module imports the emitter, the start warns.
#[tokio::test]
async fn ev_7_a_listener_without_the_emitter_warns() {
    capture();
    let _app = Factory::create_application_context::<AuditModule>()
        .await
        .unwrap();
    let log = logged();
    assert!(
        log.contains("1 `Listener` are declared but no module collects them"),
        "{log}"
    );
}

/// Refuses every request.
struct Deny;

impl CanActivate for Deny {
    /// Returns `false`.
    async fn can_activate(&self, _context: &ExecutionContext) -> Result<bool> {
        Ok(false)
    }
}

/// A module with a global guard and a listener added by hand.
struct GuardedModule {
    events: Arc<EventEmitter>,
}

impl Module for GuardedModule {
    type Imports = (Arc<EventEmitterModule>,);

    /// Takes the emitter.
    async fn create((emitter,): Self::Imports) -> Result<Self> {
        Ok(Self {
            events: emitter.get(),
        })
    }

    /// Registers the guard.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.app_guard(Deny);
    }
}

impl Export<EventEmitter> for GuardedModule {
    /// Returns the emitter.
    fn export(&self) -> Arc<EventEmitter> {
        self.events.clone()
    }
}

/// EV-10: guards do not run around listeners.
#[tokio::test]
async fn ev_10_no_guards_around_listeners() {
    let app = Factory::create_application_context::<GuardedModule>()
        .await
        .unwrap();
    let events = app.get::<EventEmitter>();
    let journal = Arc::new(Journal::default());
    events.add(noting(&journal, "x", "ran"));
    assert!(events.emit_async("x", ()).await);
    assert_eq!(journal.take(), ["ran"]);
}

/// EV-11: a test can replace the emitter, which then gets the listeners and is injected.
#[tokio::test]
async fn ev_11_the_emitter_can_be_replaced() {
    let replacement = Arc::new(EventEmitter::new());
    let module = Test::create_testing_module::<AppModule>()
        .override_provider::<EventEmitter>()
        .use_value(replacement.clone())
        .compile()
        .await
        .unwrap();
    let orders = module.get::<Orders>().unwrap();
    assert!(Arc::ptr_eq(&orders.events, &replacement));
    let mut app = module.create_application();
    app.init().await.unwrap();
    assert!(replacement.emit_async("order.paid", OrderPaid).await);
    app.close().await.unwrap();
}

/// A class with one listener of the name `NAME`.
struct Named<const EMPTY: bool>;

impl<const EMPTY: bool> Discoverable for Named<EMPTY> {
    /// Offers a listener with a bad name.
    fn discover(self: &Arc<Self>, found: &mut Discovered) {
        let name = if EMPTY { "" } else { "order..created" };
        on_event(name).bind(found, "Named::handle", || async {});
    }
}

/// A module with such a class.
struct BadName<const EMPTY: bool>;

impl<const EMPTY: bool> Module for BadName<EMPTY> {
    type Imports = (Arc<EventEmitterModule>,);

    /// Creates the module.
    async fn create(_imports: Self::Imports) -> Result<Self> {
        Ok(Self)
    }

    /// Offers the listener.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.discover(&Arc::new(Named::<EMPTY>));
    }
}

/// A bad name stops the start.
#[tokio::test]
async fn a_bad_name_stops_the_start() {
    let empty = Factory::create_application_context::<BadName<true>>().await;
    assert_eq!(
        empty.err().unwrap().to_string(),
        "invalid handler `Named::handle`: the name of the event is empty"
    );
    let part = Factory::create_application_context::<BadName<false>>().await;
    assert_eq!(
        part.err().unwrap().to_string(),
        "invalid handler `Named::handle`: the name of the event has an empty part"
    );
}
