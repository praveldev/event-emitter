//! The module that provides the emitter (`EventEmitterModule`).

use std::sync::Arc;

use pravel::{AppError, Export, Module, ModuleBuilder, ProviderCell, Result};

use crate::{EventEmitter, Listener, name::mistake};

/// Provides and exports [`EventEmitter`], and gives it the listeners of the application
/// (`EventEmitterModule.forRoot()`). Import it in the modules that emit.
///
/// Every `#[on_event]` method of a class in `providers` of any module is found, and is in place before the first
/// `on_module_init`. A listener with an empty name, or an empty part in it, stops the start.
pub struct EventEmitterModule {
    emitter: Arc<EventEmitter>,
}

impl Module for EventEmitterModule {
    type Imports = ();

    /// Creates the emitter, unless a test replaced it.
    async fn create((): ()) -> Result<Self> {
        let emitter = ProviderCell::<EventEmitter>::new()
            .get_or_init(async { Ok(Arc::new(EventEmitter::new())) })
            .await?;
        Ok(Self { emitter })
    }

    /// Collects the listeners that classes offer, and schedules the shutdown of the emitter.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        let emitter = self.emitter.clone();
        module.collect::<Listener, _>(move |listeners| {
            for listener in &listeners {
                if let Some(reason) = mistake(&listener.pattern) {
                    return Err(AppError::invalid_handler(listener.handler, reason));
                }
            }
            for listener in listeners {
                emitter.add(listener);
            }
            Ok(())
        });
        module.on_application_shutdown(&self.emitter);
    }
}

impl Export<EventEmitter> for EventEmitterModule {
    /// Returns the emitter, the same one for every importer.
    fn export(&self) -> Arc<EventEmitter> {
        self.emitter.clone()
    }
}
