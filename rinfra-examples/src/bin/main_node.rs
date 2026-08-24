use rinfra_plugins::RunOptions;

#[tokio::main]
async fn main() {
    rinfra_plugins::run(
        RunOptions::new().http_router("main", |state| {
            let admin_config = state.config.plugins.admin.clone();
            rinfra_admin::AdminBuilder::new(&admin_config.static_dir)
                .with_auth_config(&admin_config.auth)
                // Fail closed: the router closure cannot return a Result, and
                // this runs before the listener accepts anything, so exiting
                // here leaves no window where the admin API is served unauthed.
                .unwrap_or_else(|e| {
                    tracing::error!(
                        error = %e,
                        code = %e.code,
                        "admin auth bootstrap failed, refusing to start"
                    );
                    std::process::exit(1)
                })
                .build(state)
        }),
    )
    .await;
}
