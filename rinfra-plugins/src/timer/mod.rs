mod simple;

pub use simple::SimpleTimerEngine;

/// Managed engines wait for listener and plugin startup.
#[derive(Clone)]
pub(crate) struct StartupGate(pub(crate) tokio::sync::watch::Receiver<bool>);

pub(crate) fn startup_gate(
    ctx: &mut rinfra_core::PluginContext,
) -> tokio::sync::watch::Sender<bool> {
    let (ready, gate) = tokio::sync::watch::channel(false);
    ctx.set(StartupGate(gate));
    ready
}
