use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rinfra_core::config::HttpClientConfig;
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::http_client::{HttpClient, HttpMethod, HttpRequest, HttpResponse};
use rinfra_core::resilience::{CircuitBreaker, CircuitBreakerConfig};

const MAX_ORIGINS: usize = 1024;

enum Breakers {
    Disabled,
    Shared(Arc<CircuitBreaker>),
    PerOrigin {
        config: CircuitBreakerConfig,
        entries: Mutex<HashMap<String, (Instant, Arc<CircuitBreaker>)>>,
    },
}

impl Breakers {
    fn select(&self, url: &str) -> Option<Arc<CircuitBreaker>> {
        let (config, entries) = match self {
            Self::Disabled => return None,
            Self::Shared(cb) => return Some(cb.clone()),
            Self::PerOrigin { config, entries } => (config, entries),
        };
        let url = reqwest::Url::parse(url).ok()?;
        if !matches!(url.scheme(), "http" | "https") {
            return None;
        }
        // Normalizes default ports and excludes credentials, path and query.
        let key = url.origin().ascii_serialization();
        let mut entries = entries.lock().unwrap();
        if let Some((last, cb)) = entries.get_mut(&key) {
            *last = Instant::now();
            return Some(cb.clone());
        }
        // Bound memory even for user-supplied destinations. Never evict a
        // group with outstanding requests or share a fallback breaker.
        if entries.len() >= MAX_ORIGINS {
            let oldest = entries
                .iter()
                .filter(|(_, (_, cb))| Arc::strong_count(cb) == 1)
                .min_by_key(|(_, (last, _))| *last)
                .map(|(key, _)| key.clone())?;
            entries.remove(&oldest);
        }
        let cb = Arc::new(CircuitBreaker::new("http_client", config.clone()));
        entries.insert(key, (Instant::now(), cb.clone()));
        Some(cb)
    }
}

/// HTTP client backed by `reqwest` with configurable timeout, retry, and
/// optional circuit breaker for fail-fast protection.
pub struct ReqwestHttpClient {
    client: reqwest::Client,
    max_retries: u32,
    max_response_bytes: usize,
    retry_delay: Duration,
    breakers: Breakers,
}

impl ReqwestHttpClient {
    pub fn new(config: &HttpClientConfig) -> Result<Self, AppError> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(config.timeout_secs))
            .user_agent(&config.user_agent)
            .build()
            .map_err(|e| {
                AppError::new(
                    ErrorCode::HttpRequestFailed,
                    format!("failed to build HTTP client: {e}"),
                )
            })?;

        Ok(Self::from_client_with_config(client, config))
    }

    /// Keep the host's TLS, proxy, user agent, connection pool and timeouts.
    pub fn from_client(client: reqwest::Client) -> Self {
        Self::from_client_with_config(client, &HttpClientConfig::default())
    }

    /// Apply retry and response buffering settings to a host client. As with
    /// `new`, the low-level adapter leaves breakers off. The built-in plugin
    /// installs the configured per-origin policy, or call `with_origin_breakers`.
    pub fn from_client_with_config(client: reqwest::Client, config: &HttpClientConfig) -> Self {
        Self {
            client,
            max_retries: config.max_retries,
            max_response_bytes: match config.max_response_bytes {
                0 => usize::MAX,
                limit => limit,
            },
            retry_delay: Duration::from_millis(config.retry_delay_ms),
            breakers: Breakers::Disabled,
        }
    }

    /// Reuse the configured connection pool for streaming or SDK-specific
    /// requests. The wrapper's retry, breaker and buffering policies do not apply.
    pub fn client(&self) -> &reqwest::Client {
        &self.client
    }

    /// Explicitly share a breaker across this client's destinations.
    pub fn with_circuit_breaker(mut self, breaker: Arc<CircuitBreaker>) -> Self {
        self.breakers = Breakers::Shared(breaker);
        self
    }

    /// Isolate failures by scheme, host and effective port.
    pub fn with_origin_breakers(mut self, config: CircuitBreakerConfig) -> Self {
        self.breakers = Breakers::PerOrigin {
            config,
            entries: Mutex::default(),
        };
        self
    }
}

fn retryable(request: &HttpRequest) -> bool {
    matches!(
        request.method,
        HttpMethod::Get
            | HttpMethod::Head
            | HttpMethod::Options
            | HttpMethod::Put
            | HttpMethod::Delete
    ) || request
        .headers
        .iter()
        .any(|(key, value)| key.eq_ignore_ascii_case("idempotency-key") && !value.trim().is_empty())
}

#[async_trait]
impl HttpClient for ReqwestHttpClient {
    async fn request(&self, req: HttpRequest) -> Result<HttpResponse, AppError> {
        let breaker = self.breakers.select(&req.url);
        self.request_with_breaker(req, breaker.as_deref()).await
    }
}

impl ReqwestHttpClient {
    /// Override grouping for one call, or pass None to disable breaking
    /// while keeping the adapter's retry and response limits.
    pub async fn request_with_breaker(
        &self,
        req: HttpRequest,
        breaker: Option<&CircuitBreaker>,
    ) -> Result<HttpResponse, AppError> {
        if let Some(cb) = breaker {
            if !cb.allow_request() {
                return Err(AppError::new(
                    ErrorCode::CircuitBreakerOpen,
                    format!("circuit breaker '{}' is open", cb.name()),
                ));
            }
        }

        let mut last_err = None;
        let retries = if retryable(&req) { self.max_retries } else { 0 };

        for attempt in 0..=retries {
            if attempt > 0 {
                tracing::debug!(attempt, "retrying HTTP request");
                tokio::time::sleep(self.retry_delay).await;
            }

            match self.do_request(&req).await {
                Ok(resp) => {
                    if let Some(cb) = breaker {
                        if resp.is_success() {
                            cb.record_success();
                        } else if resp.status >= 500 {
                            cb.record_failure();
                        }
                    }
                    return Ok(resp);
                }
                Err(e) => {
                    if let Some(cb) = breaker {
                        cb.record_failure();
                    }
                    if e.code == ErrorCode::InvalidArgument {
                        return Err(e);
                    }
                    last_err = Some(e);
                }
            }
        }

        Err(last_err.expect("retry loop executed at least once"))
    }
}

impl ReqwestHttpClient {
    async fn do_request(&self, req: &HttpRequest) -> Result<HttpResponse, AppError> {
        let method = match req.method {
            HttpMethod::Get => reqwest::Method::GET,
            HttpMethod::Post => reqwest::Method::POST,
            HttpMethod::Put => reqwest::Method::PUT,
            HttpMethod::Delete => reqwest::Method::DELETE,
            HttpMethod::Patch => reqwest::Method::PATCH,
            HttpMethod::Head => reqwest::Method::HEAD,
            HttpMethod::Options => reqwest::Method::OPTIONS,
        };

        let mut builder = self.client.request(method, &req.url);

        for (k, v) in &req.headers {
            builder = builder.header(k.as_str(), v.as_str());
        }

        if !req.body.is_empty() {
            builder = builder.body(req.body.clone());
        }

        if let Some(secs) = req.timeout_secs {
            builder = builder.timeout(Duration::from_secs(secs));
        }

        let mut response = builder.send().await.map_err(|e| {
            if e.is_timeout() {
                AppError::new(ErrorCode::HttpTimeout, "HTTP request timed out")
            } else {
                AppError::new(
                    ErrorCode::HttpRequestFailed,
                    format!("HTTP request failed: {}", e.without_url()),
                )
            }
        })?;

        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
            .collect();
        let oversized = || {
            AppError::new(
                ErrorCode::InvalidArgument,
                "HTTP response exceeds max_response_bytes",
            )
        };
        if response
            .content_length()
            .is_some_and(|n| n > self.max_response_bytes as u64)
        {
            return Err(oversized());
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|e| {
            AppError::new(
                ErrorCode::HttpRequestFailed,
                format!("failed to read response: {}", e.without_url()),
            )
        })? {
            if chunk.len() > self.max_response_bytes - body.len() {
                return Err(oversized());
            }
            body.extend_from_slice(&chunk);
        }

        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_config() -> HttpClientConfig {
        HttpClientConfig {
            enabled: true,
            timeout_secs: 10,
            user_agent: "rinfra-test/0.1".into(),
            max_retries: 0,
            retry_delay_ms: 100,
            max_response_bytes: 1024,
            circuit_breaker: None,
        }
    }

    #[test]
    fn origin_breakers_normalize_ports_and_bound_the_number_of_destinations() {
        let breakers = Breakers::PerOrigin {
            config: Default::default(),
            entries: Mutex::default(),
        };
        let first = breakers.select("https://EXAMPLE.com:443/one?x=1").unwrap();
        assert!(Arc::ptr_eq(
            &first,
            &breakers.select("https://example.com/two").unwrap()
        ));
        assert!(!Arc::ptr_eq(
            &first,
            &breakers.select("http://example.com:443").unwrap()
        ));
        for i in 0..MAX_ORIGINS {
            breakers
                .select(&format!("https://service-{i}.example.com"))
                .unwrap();
        }
        assert!(Arc::ptr_eq(
            &first,
            &breakers.select("https://example.com/").unwrap()
        ));
        let Breakers::PerOrigin { entries, .. } = breakers else {
            unreachable!()
        };
        assert_eq!(entries.lock().unwrap().len(), MAX_ORIGINS);
    }

    #[test]
    fn post_and_patch_require_an_idempotency_key_for_retries() {
        for method in [HttpMethod::Post, HttpMethod::Patch] {
            let req = HttpRequest::new(method, "http://localhost");
            assert!(!retryable(&req));
            assert!(retryable(&req.header("Idempotency-Key", "operation-1")));
        }
    }

    #[tokio::test]
    async fn zero_removes_buffer_limit_and_sdk_can_stream_past_wrapper_limit() {
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", socket.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let router = axum::Router::new().route("/", axum::routing::get(|| async { "payload" }));
            axum::serve(socket, router).await.unwrap();
        });
        let mut cfg = default_config();
        cfg.max_response_bytes = 3;
        let limited = ReqwestHttpClient::new(&cfg).unwrap();
        assert_eq!(
            limited.get(&url).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        let mut response = limited.client().get(&url).send().await.unwrap();
        assert!(response.chunk().await.unwrap().is_some());
        cfg.max_response_bytes = 0;
        let unlimited = ReqwestHttpClient::new(&cfg).unwrap();
        assert_eq!(unlimited.get(&url).await.unwrap().body, b"payload");
        server.abort();
    }

    #[test]
    fn test_client_creation() {
        let client = ReqwestHttpClient::new(&default_config());
        assert!(client.is_ok());
    }

    /// Requires network access.
    #[tokio::test]
    #[ignore]
    async fn test_get_httpbin() {
        let client = ReqwestHttpClient::new(&default_config()).unwrap();
        let resp = client.get("https://httpbin.org/get").await.unwrap();
        assert_eq!(resp.status, 200);
        assert!(resp.is_success());
        assert!(!resp.body.is_empty());
    }

    /// Requires network access.
    #[tokio::test]
    #[ignore]
    async fn test_post_httpbin() {
        let client = ReqwestHttpClient::new(&default_config()).unwrap();
        let resp = client
            .post("https://httpbin.org/post", b"hello".to_vec())
            .await
            .unwrap();
        assert_eq!(resp.status, 200);
        assert!(resp.body_text().contains("hello"));
    }

    #[tokio::test]
    async fn test_request_to_invalid_url() {
        let client = ReqwestHttpClient::new(&default_config()).unwrap();
        let result = client.get("http://localhost:1").await;
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().code, ErrorCode::HttpRequestFailed);
    }

    #[tokio::test]
    async fn test_timeout() {
        let mut config = default_config();
        config.timeout_secs = 1;
        let client = ReqwestHttpClient::new(&config).unwrap();
        let req = HttpRequest::get("https://httpbin.org/delay/10").timeout(1);
        let result = client.request(req).await;
        assert!(result.is_err());
    }
}
