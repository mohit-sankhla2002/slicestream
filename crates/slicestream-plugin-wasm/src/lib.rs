//! Sandboxed WebAssembly (WASI Preview 2 Component Model) plugin host for
//! SliceStream.
//!
//! Every `.wasm` component is compiled once at startup, then executed per hook
//! invocation inside a fresh isolated [`wasmtime::Store`] with:
//! - hard linear-memory limits (`max_memory_bytes`),
//! - hard fuel limits (`max_fuel`) and wall-clock epoch interruption (`timeout`),
//! - zero host filesystem, network, or environment access by default.
//!
//! This crate forbids `unsafe` code (`#![forbid(unsafe_code)]`) and uses only
//! `wasmtime`'s safe Component Model bindings.

#![forbid(unsafe_code)]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use wasmtime::component::{Component, Linker, ResourceTable};
use wasmtime::{Config, Engine, Store, StoreLimits, StoreLimitsBuilder};
use wasmtime_wasi::{WasiCtx, WasiCtxBuilder, WasiCtxView, WasiView};

wasmtime::component::bindgen!({
    path: "../../wit/slicestream-plugin.wit",
    world: "slicestream-plugin",
});

pub use exports::slicestream::plugin::handler::Guest;
pub use slicestream::plugin::types::{
    BeforeStoreDecision as WasmBeforeStoreDecision, HttpRequest as WasmHttpRequest,
    HttpResponse as WasmHttpResponse,
};

/// Default per-invocation linear memory cap (64 MiB).
pub const DEFAULT_MAX_MEMORY_BYTES: usize = 64 * 1024 * 1024;
/// Default per-invocation instruction fuel cap.
pub const DEFAULT_MAX_FUEL: u64 = 50_000_000;

/// Resource limits and configuration for a loaded WASM plugin component.
#[derive(Debug, Clone)]
pub struct WasmPluginOptions {
    pub name: String,
    pub config_json: String,
    pub max_memory_bytes: usize,
    pub max_fuel: u64,
    pub timeout: Duration,
}

impl Default for WasmPluginOptions {
    fn default() -> Self {
        Self {
            name: String::new(),
            config_json: "{}".to_owned(),
            max_memory_bytes: DEFAULT_MAX_MEMORY_BYTES,
            max_fuel: DEFAULT_MAX_FUEL,
            timeout: Duration::from_secs(5),
        }
    }
}

struct HostState {
    wasi: WasiCtx,
    table: ResourceTable,
    limits: StoreLimits,
}

impl WasiView for HostState {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

/// Compiled, immutable WASM plugin component ready for concurrent invocations.
pub struct WasmPluginRuntime {
    engine: Engine,
    component: Component,
    linker: Arc<Linker<HostState>>,
    options: WasmPluginOptions,
}

impl std::fmt::Debug for WasmPluginRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WasmPluginRuntime")
            .field("name", &self.options.name)
            .field("max_memory_bytes", &self.options.max_memory_bytes)
            .field("max_fuel", &self.options.max_fuel)
            .field("timeout", &self.options.timeout)
            .finish()
    }
}

impl WasmPluginRuntime {
    /// Load and compile a `.wasm` component from disk and verify `init(config_json)`.
    pub fn from_file(path: &Path, options: WasmPluginOptions) -> anyhow::Result<Self> {
        let bytes = std::fs::read(path)
            .with_context(|| format!("reading WASM plugin {}", path.display()))?;
        Self::from_bytes(&bytes, options)
            .with_context(|| format!("compiling WASM plugin {}", path.display()))
    }

    /// Compile a `.wasm` component from raw bytes and verify `init(config_json)`.
    pub fn from_bytes(bytes: &[u8], options: WasmPluginOptions) -> anyhow::Result<Self> {
        let mut cfg = Config::new();
        cfg.wasm_component_model(true);
        cfg.consume_fuel(true);
        cfg.epoch_interruption(true);

        let engine = Engine::new(&cfg).context("creating wasmtime engine")?;
        let component =
            Component::from_binary(&engine, bytes).context("compiling WASI P2 component")?;

        let mut linker: Linker<HostState> = Linker::new(&engine);
        wasmtime_wasi::p2::add_to_linker_sync(&mut linker)
            .context("adding WASI P2 imports to linker")?;

        let runtime = Self {
            engine,
            component,
            linker: Arc::new(linker),
            options,
        };

        // Smoke-test instantiation + init so misconfigured or invalid plugins fail fast.
        runtime.run_call(|bindings, store| {
            bindings
                .slicestream_plugin_handler()
                .call_init(store, &runtime.options.config_json)
        })?;

        Ok(runtime)
    }

    /// Plugin options (memory cap, fuel cap, timeout).
    pub fn options(&self) -> &WasmPluginOptions {
        &self.options
    }

    fn new_store(&self) -> anyhow::Result<Store<HostState>> {
        // Sandboxed WASI context: no preopened host directories, no host env, no sockets.
        let wasi = WasiCtxBuilder::new().build();
        let limits = StoreLimitsBuilder::new()
            .memory_size(self.options.max_memory_bytes)
            .instances(8)
            .tables(16)
            .build();
        let mut store = Store::new(
            &self.engine,
            HostState {
                wasi,
                table: ResourceTable::new(),
                limits,
            },
        );
        store.limiter(|state| &mut state.limits);
        store
            .set_fuel(self.options.max_fuel)
            .context("setting WASM fuel limit")?;
        store.set_epoch_deadline(1);
        Ok(store)
    }

    fn run_call<T, F>(&self, f: F) -> anyhow::Result<T>
    where
        F: FnOnce(&SlicestreamPlugin, &mut Store<HostState>) -> wasmtime::Result<Result<T, String>>,
    {
        let mut store = self.new_store()?;
        // Wall-clock deadline thread bumps epoch once after `timeout` to interrupt any trap/loop.
        let engine = self.engine.clone();
        let timeout = self.options.timeout;
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done_flag = Arc::clone(&done);
        let timer = std::thread::spawn(move || {
            let step = Duration::from_millis(25);
            let mut elapsed = Duration::ZERO;
            while elapsed < timeout {
                if done_flag.load(std::sync::atomic::Ordering::Acquire) {
                    return;
                }
                std::thread::sleep(step.min(timeout.saturating_sub(elapsed)));
                elapsed += step;
            }
            if !done_flag.load(std::sync::atomic::Ordering::Acquire) {
                engine.increment_epoch();
            }
        });

        let exec_res = (|| {
            let bindings =
                SlicestreamPlugin::instantiate(&mut store, &self.component, &self.linker)
                    .context("instantiating WASM plugin component")?;
            let init_res = bindings
                .slicestream_plugin_handler()
                .call_init(&mut store, &self.options.config_json)
                .context("calling WASM plugin init()")?;
            if let Err(msg) = init_res {
                bail!("plugin init failed: {msg}");
            }
            match f(&bindings, &mut store) {
                Ok(Ok(val)) => Ok(val),
                Ok(Err(msg)) => bail!("plugin returned error: {msg}"),
                Err(trap) => bail!("WASM trap/limit exceeded: {trap}"),
            }
        })();

        done.store(true, std::sync::atomic::Ordering::Release);
        let _ = timer.join();
        exec_res
    }

    pub fn on_instance_stored(&self, event_json: &str) -> Result<(), String> {
        self.run_call(|b, s| {
            b.slicestream_plugin_handler()
                .call_on_instance_stored(s, event_json)
        })
        .map_err(|e| e.to_string())
    }

    pub fn on_study_stable(&self, event_json: &str) -> Result<(), String> {
        self.run_call(|b, s| {
            b.slicestream_plugin_handler()
                .call_on_study_stable(s, event_json)
        })
        .map_err(|e| e.to_string())
    }

    pub fn on_deleted(&self, hook: &str, event_json: &str) -> Result<(), String> {
        self.run_call(|b, s| {
            b.slicestream_plugin_handler()
                .call_on_deleted(s, hook, event_json)
        })
        .map_err(|e| e.to_string())
    }

    pub fn on_before_store(&self, meta_json: &str) -> Result<WasmBeforeStoreDecision, String> {
        self.run_call(|b, s| {
            b.slicestream_plugin_handler()
                .call_on_before_store(s, meta_json)
        })
        .map_err(|e| e.to_string())
    }

    pub fn on_route_decide(&self, meta_json: &str) -> Result<Vec<String>, String> {
        self.run_call(|b, s| {
            b.slicestream_plugin_handler()
                .call_on_route_decide(s, meta_json)
        })
        .map_err(|e| e.to_string())
    }

    pub fn handle_http(&self, req: &WasmHttpRequest) -> Result<WasmHttpResponse, String> {
        self.run_call(|b, s| b.slicestream_plugin_handler().call_handle_http(s, req))
            .map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_wasm_bytes() {
        let err =
            WasmPluginRuntime::from_bytes(b"not a wasm component", WasmPluginOptions::default())
                .unwrap_err();
        assert!(
            err.to_string().contains("compiling WASI P2 component"),
            "{err:#}"
        );
    }

    #[test]
    fn default_options_have_safe_caps() {
        let opts = WasmPluginOptions::default();
        assert_eq!(opts.max_memory_bytes, DEFAULT_MAX_MEMORY_BYTES);
        assert_eq!(opts.max_fuel, DEFAULT_MAX_FUEL);
        assert_eq!(opts.timeout, Duration::from_secs(5));
    }
}
