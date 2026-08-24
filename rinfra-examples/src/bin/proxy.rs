use rinfra_core::cluster::METADATA_SERVICE_NAME;
use rinfra_plugins::RunOptions;

#[tokio::main]
async fn main() {
    rinfra_plugins::run(
        RunOptions::new()
            .http_router("main", rinfra_examples::proxy::proxy_router)
            // Advertised under the canonical key the gateway and all language
            // SDKs filter on.
            .metadata(vec![(METADATA_SERVICE_NAME, "proxy")]),
    )
    .await;
}