use super::*;
use crate::script::{JsEngine, PythonEngine};
use rinfra_core::script::{ScriptEngine, ScriptEngineRegistry};

/// Helper: get or create the shared `ScriptEngineRegistry` in `PluginContext`.
fn ensure_script_registry(ctx: &mut PluginContext) {
    if ctx.get::<ScriptEngineRegistry>().is_none() {
        ctx.set(ScriptEngineRegistry::new());
    }
}

pub struct WasmScriptPlugin {
    manifest: PluginManifest,
}

impl WasmScriptPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("script.wasm", "0.1.0", "WASM script engine"),
        }
    }
}

#[async_trait]
impl Plugin for WasmScriptPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    fn validate(&self, config: &RinfraConfig) -> Result<(), AppError> {
        if config.plugins.script.wasm.enabled {
            return Err(AppError::new(
                ErrorCode::ConfigValidationFailed,
                "plugins.script.wasm is not implemented by the built-in plugin",
            ));
        }
        Ok(())
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        self.validate(ctx.config())
    }
}

pub struct PythonScriptPlugin {
    manifest: PluginManifest,
}

impl PythonScriptPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("script.python", "0.1.0", "Python script engine"),
        }
    }
}

#[async_trait]
impl Plugin for PythonScriptPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = ctx.config().plugins.script.python.clone();
        if !cfg.enabled {
            return Ok(());
        }
        ensure_script_registry(ctx);
        let engine: Arc<dyn ScriptEngine> = Arc::new(PythonEngine::new(cfg));
        ctx.get_mut::<ScriptEngineRegistry>()
            .unwrap()
            .register(engine)?;
        info!("initialized Python script engine");
        Ok(())
    }
}

pub struct JsScriptPlugin {
    manifest: PluginManifest,
}

impl JsScriptPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("script.js", "0.1.0", "JavaScript script engine"),
        }
    }
}

#[async_trait]
impl Plugin for JsScriptPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = ctx.config().plugins.script.js.clone();
        if !cfg.enabled {
            return Ok(());
        }
        ensure_script_registry(ctx);
        let engine: Arc<dyn ScriptEngine> = Arc::new(JsEngine::new(cfg));
        ctx.get_mut::<ScriptEngineRegistry>()
            .unwrap()
            .register(engine)?;
        info!("initialized JavaScript script engine");
        Ok(())
    }
}
