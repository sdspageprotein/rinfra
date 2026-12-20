use std::path::Path;

use rinfra_core::config::RinfraConfig;
use rinfra_core::error::{AppError, ErrorCode};
use serde_json::Value;
use tracing::{debug, info};

/// Load config from a YAML string.
pub fn load_from_str(yaml: &str) -> Result<RinfraConfig, AppError> {
    let config: RinfraConfig = serde_yaml::from_str(yaml).map_err(|e| {
        AppError::new(
            ErrorCode::ConfigParseFailed,
            format!("failed to parse YAML config: {e}"),
        )
    })?;

    // Best effort: the raw re-parse only drives the unknown-key warning, so a
    // shape serde_json cannot represent must not fail a config that already
    // deserialized successfully.
    if let Ok(raw) = serde_yaml::from_str::<Value>(yaml) {
        warn_unknown_keys(&raw, &config);
    }

    Ok(config)
}

/// Load config from a YAML file.
pub fn load_from_file(path: &Path) -> Result<RinfraConfig, AppError> {
    let content = std::fs::read_to_string(path).map_err(|e| {
        AppError::new(
            ErrorCode::ConfigFileMissing,
            format!("config file '{}' not found: {e}", path.display()),
        )
    })?;
    info!(path = %path.display(), "config loaded");
    let mut config = load_from_str(&content)?;
    config.config_path = path.display().to_string();
    Ok(config)
}

/// Apply environment variable overrides with prefix `RINFRA_`.
/// Uses double underscores as path separators: `RINFRA_APP__NAME` -> `app.name`.
///
/// Internally serializes config to `serde_json::Value`, merges env vars,
/// then deserializes back. Supports arbitrary nesting depth.
pub fn apply_env_overrides(config: &mut RinfraConfig) {
    let mut value = serde_json::to_value(&*config).unwrap_or(Value::Object(Default::default()));
    let count = merge_env_into_value(&mut value);
    if count > 0 {
        match serde_json::from_value::<RinfraConfig>(value) {
            Ok(updated) => {
                *config = updated;
                info!(overrides = count, "applied env overrides");
            }
            Err(e) => {
                tracing::warn!(error = %e, "env overrides produced invalid config, keeping original");
            }
        }
    }
}

/// Load config from file, then apply env overrides via Value intermediate layer.
pub fn load_with_env(path: &Path) -> Result<RinfraConfig, AppError> {
    let content = std::fs::read_to_string(path).map_err(|e| {
        AppError::new(
            ErrorCode::ConfigFileMissing,
            format!("config file '{}' not found: {e}", path.display()),
        )
    })?;
    info!(path = %path.display(), "config loaded");

    let mut value: Value = serde_yaml::from_str(&content).map_err(|e| {
        AppError::new(
            ErrorCode::ConfigParseFailed,
            format!("failed to parse YAML config: {e}"),
        )
    })?;

    let count = merge_env_into_value(&mut value);
    if count > 0 {
        info!(overrides = count, "applied env overrides");
    }

    serde_json::from_value::<RinfraConfig>(value.clone())
        // Runs after the env merge so an override typo is reported too.
        .inspect(|config| warn_unknown_keys(&value, config))
        .map(|mut config| {
            config.config_path = path.display().to_string();
            config
        })
        .map_err(|e| {
            AppError::new(
                ErrorCode::ConfigParseFailed,
                format!("config deserialization failed after env override: {e}"),
            )
        })
}

/// Reports config keys that the model does not know about.
///
/// A misspelled or obsolete key deserializes silently — serde fills the field
/// it never found with a default — so the setting appears to be applied while
/// having no effect at all. Comparing the raw tree against the serialized model
/// surfaces exactly those keys.
fn warn_unknown_keys(raw: &Value, model: &RinfraConfig) {
    let Ok(known) = serde_json::to_value(model) else {
        return;
    };
    let mut unknown = Vec::new();
    collect_unknown_keys(raw, &known, "", &mut unknown);
    if unknown.is_empty() {
        return;
    }
    unknown.sort();
    // Only key paths are logged, never their values: config can hold secrets.
    tracing::warn!(
        count = unknown.len(),
        keys = %unknown.join(", "),
        "unknown config keys ignored (they have no effect)"
    );
}

fn collect_unknown_keys(raw: &Value, known: &Value, path: &str, out: &mut Vec<String>) {
    match (raw, known) {
        (Value::Object(raw_map), Value::Object(known_map)) => {
            for (key, raw_child) in raw_map {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                // `business` is an untyped extension point owned by the
                // application, so anything under it is legitimate.
                if child_path == "business" {
                    continue;
                }
                match known_map.get(key) {
                    Some(known_child) => {
                        collect_unknown_keys(raw_child, known_child, &child_path, out)
                    }
                    None => out.push(child_path),
                }
            }
        }
        (Value::Array(raw_items), Value::Array(known_items)) => {
            // Positional pairing: element i of the raw list corresponds to
            // element i of the deserialized list.
            for (index, (raw_child, known_child)) in
                raw_items.iter().zip(known_items.iter()).enumerate()
            {
                collect_unknown_keys(raw_child, known_child, &format!("{path}[{index}]"), out);
            }
        }
        _ => {}
    }
}

/// Scan all `RINFRA_` prefixed env vars and merge them into the Value tree.
/// Returns the number of overrides applied.
fn merge_env_into_value(value: &mut Value) -> usize {
    let mut count = 0;
    for (key, val) in std::env::vars() {
        if let Some(stripped) = key.strip_prefix("RINFRA_") {
            if stripped.is_empty() {
                continue;
            }
            let segments: Vec<String> = stripped.split("__").map(|s| s.to_lowercase()).collect();
            set_nested(value, &segments, &val);
            debug!(key = %key, path = %segments.join("."), "config override from env");
            count += 1;
        }
    }
    count
}

/// Recursively navigate into the Value tree along `path`, creating intermediate
/// Object nodes as needed, and set the leaf to the parsed env value.
fn set_nested(root: &mut Value, path: &[String], raw: &str) {
    if path.is_empty() {
        return;
    }

    if path.len() == 1 {
        if let Value::Object(map) = root {
            map.insert(path[0].clone(), parse_env_value(raw));
        }
        return;
    }

    if let Value::Object(map) = root {
        let child = map
            .entry(&path[0])
            .or_insert_with(|| Value::Object(Default::default()));
        set_nested(child, &path[1..], raw);
    }
}

/// Auto-detect the type of an env var value.
/// Priority: bool > u64 > f64 > string.
fn parse_env_value(raw: &str) -> Value {
    match raw.to_lowercase().as_str() {
        "true" => return Value::Bool(true),
        "false" => return Value::Bool(false),
        _ => {}
    }

    if let Ok(n) = raw.parse::<u64>() {
        return Value::Number(n.into());
    }

    if let Ok(f) = raw.parse::<f64>()
        && f.is_finite()
        && let Some(n) = serde_json::Number::from_f64(f)
    {
        return Value::Number(n);
    }

    Value::String(raw.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Serializes the tests that mutate process-wide environment variables.
    /// Two of them override the same key, so running in parallel lets one clear
    /// the other's value between `set_var` and the assertion.
    static ENV_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Ignores poisoning: a panic in one env test must not cascade into the rest.
    fn env_guard() -> std::sync::MutexGuard<'static, ()> {
        ENV_GUARD.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[test]
    fn test_load_from_str_valid_yaml() {
        let yaml = "app:\n  name: hello\n";
        let config = load_from_str(yaml).unwrap();
        assert_eq!(config.app.name, "hello");
    }

    #[test]
    fn test_load_from_str_invalid_yaml_returns_error() {
        let yaml = "{{invalid yaml";
        let result = load_from_str(yaml);
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().code, ErrorCode::ConfigParseFailed);
    }

    #[test]
    fn test_load_from_file_missing_returns_error() {
        let result = load_from_file(Path::new("/nonexistent/rinfra.yaml"));
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().code, ErrorCode::ConfigFileMissing);
    }

    #[test]
    fn test_apply_env_overrides() {
        let _guard = env_guard();
        let mut config = RinfraConfig::default();
        assert_eq!(config.app.name, "rinfra-app");

        unsafe { std::env::set_var("RINFRA_APP__NAME", "overridden") };
        apply_env_overrides(&mut config);
        assert_eq!(config.app.name, "overridden");
        unsafe { std::env::remove_var("RINFRA_APP__NAME") };
    }

    #[test]
    fn test_apply_env_overrides_log_level() {
        let _guard = env_guard();
        let mut config = RinfraConfig::default();
        unsafe { std::env::set_var("RINFRA_PLUGINS__LOG__STDOUT__LEVEL", "trace") };
        apply_env_overrides(&mut config);
        assert_eq!(config.plugins.log.stdout.level, "trace");
        unsafe { std::env::remove_var("RINFRA_PLUGINS__LOG__STDOUT__LEVEL") };
    }

    #[test]
    fn test_deep_nested_override_cluster_mode() {
        let _guard = env_guard();
        let mut config = RinfraConfig::default();
        assert_eq!(config.plugins.cluster.mode, "standalone");

        unsafe { std::env::set_var("RINFRA_PLUGINS__CLUSTER__MODE", "cluster") };
        apply_env_overrides(&mut config);
        assert_eq!(config.plugins.cluster.mode, "cluster");
        unsafe { std::env::remove_var("RINFRA_PLUGINS__CLUSTER__MODE") };
    }

    #[test]
    fn test_bool_auto_detection() {
        let v = parse_env_value("true");
        assert_eq!(v, Value::Bool(true));
        let v = parse_env_value("FALSE");
        assert_eq!(v, Value::Bool(false));
    }

    #[test]
    fn test_integer_auto_detection() {
        let v = parse_env_value("8090");
        assert_eq!(v, Value::Number(8090u64.into()));
    }

    #[test]
    fn test_float_auto_detection() {
        let v = parse_env_value("2.5");
        assert!(v.is_number());
        assert!((v.as_f64().unwrap() - 2.5).abs() < f64::EPSILON);
    }

    #[test]
    fn test_string_fallback() {
        let v = parse_env_value("hello-world");
        assert_eq!(v, Value::String("hello-world".to_string()));
    }

    #[test]
    fn test_deep_override_app_name() {
        let _guard = env_guard();
        let mut config = RinfraConfig::default();
        assert_eq!(config.app.name, "rinfra-app");

        unsafe { std::env::set_var("RINFRA_APP__NAME", "overridden") };
        apply_env_overrides(&mut config);
        assert_eq!(config.app.name, "overridden");
        unsafe { std::env::remove_var("RINFRA_APP__NAME") };
    }

    #[test]
    fn test_set_nested_creates_intermediate_objects() {
        let mut val = Value::Object(Default::default());
        set_nested(
            &mut val,
            &["a".to_string(), "b".to_string(), "c".to_string()],
            "42",
        );
        assert_eq!(val["a"]["b"]["c"], Value::Number(42u64.into()));
    }

    #[test]
    fn test_merge_env_skips_non_rinfra_vars() {
        let _guard = env_guard();
        let mut val = Value::Object(Default::default());
        let count = merge_env_into_value(&mut val);
        // Should not panic; count depends on any RINFRA_ vars in test env
        assert!(count < 1000);
    }

    /// The shipped examples must survive the startup validation added in
    /// `rinfra_core::config::validate`; a shipped file that cannot boot would
    /// be worse than no example at all.
    #[test]
    fn test_example_configs_pass_startup_validation() {
        for name in [
            "main.example.yaml",
            "standalone.example.yaml",
            "worker.example.yaml",
        ] {
            let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("..")
                .join("config")
                .join(name);
            let config = load_from_file(&path)
                .unwrap_or_else(|e| panic!("{name} should parse: {}", e.message));
            rinfra_core::config::validate(&config)
                .unwrap_or_else(|e| panic!("{name} should pass validation: {}", e.message));
        }
    }

    // ── Unknown key detection ────────────────────────────────────────

    /// Mirrors what `warn_unknown_keys` logs, so the paths can be asserted.
    fn unknown_keys(yaml: &str) -> Vec<String> {
        let config = load_from_str(yaml).unwrap();
        let known = serde_json::to_value(&config).unwrap();
        let raw: Value = serde_yaml::from_str(yaml).unwrap();
        let mut out = Vec::new();
        collect_unknown_keys(&raw, &known, "", &mut out);
        out.sort();
        out
    }

    #[test]
    fn test_collect_unknown_keys_reports_full_path_of_nested_key() {
        let yaml = "\
plugins:
  net:
    listeners:
      - name: main
        protocol: http
        bind: \"0.0.0.0:8080\"
        http:
          middleware:
            cors:
              enabled: true
              allow_methods: [GET, POST]
";
        assert_eq!(
            unknown_keys(yaml),
            vec!["plugins.net.listeners[0].http.middleware.cors.allow_methods"]
        );
    }

    #[test]
    fn test_collect_unknown_keys_valid_config_reports_nothing() {
        let yaml = "\
app:
  name: demo
  version: 1.0.0
plugins:
  ratelimit:
    memory:
      enabled: true
      requests_per_second: 10
      burst_size: 20
      max_keys: 1000
      idle_ttl_secs: 60
";
        assert!(unknown_keys(yaml).is_empty());
    }

    #[test]
    fn test_collect_unknown_keys_example_configs_report_nothing() {
        for name in [
            "main.example.yaml",
            "standalone.example.yaml",
            "worker.example.yaml",
        ] {
            let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("..")
                .join("config")
                .join(name);
            let yaml = std::fs::read_to_string(&path).unwrap();
            let keys = unknown_keys(&yaml);
            assert!(
                keys.is_empty(),
                "{name} contains keys the model ignores: {keys:?}"
            );
        }
    }

    #[test]
    fn test_collect_unknown_keys_skips_business_subtree() {
        let yaml = "\
app:
  name: demo
business:
  jwt_secret: whatever
  a:
    b:
      c: 1
";
        assert!(unknown_keys(yaml).is_empty());
    }

    #[test]
    fn test_collect_unknown_keys_reports_top_level_typo() {
        let yaml = "\
app:
  name: demo
plugin:
  net: {}
";
        assert_eq!(unknown_keys(yaml), vec!["plugin"]);
    }

    #[test]
    fn test_collect_unknown_keys_reports_each_listener_separately() {
        let yaml = "\
plugins:
  net:
    listeners:
      - name: first
        protocol: http
        bind: \"0.0.0.0:8080\"
      - name: second
        protocol: http
        bind: \"0.0.0.0:8081\"
        http:
          ws:
            enabled: true
            ping_interval: 5
";
        assert_eq!(
            unknown_keys(yaml),
            vec!["plugins.net.listeners[1].http.ws.ping_interval"]
        );
    }

    #[test]
    fn test_load_with_env_override_is_not_reported_as_unknown() {
        let _guard = env_guard();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rinfra.yaml");
        std::fs::write(&path, "app:\n  name: from-file\n").unwrap();

        unsafe { std::env::set_var("RINFRA_APP__NAME", "from-env") };
        let config = load_with_env(&path).unwrap();
        unsafe { std::env::remove_var("RINFRA_APP__NAME") };

        assert_eq!(config.app.name, "from-env");

        // The merged tree is what gets checked, and `app.name` is a real field.
        let value: Value = serde_yaml::from_str("app:\n  name: from-env\n").unwrap();
        let known = serde_json::to_value(&config).unwrap();
        let mut out = Vec::new();
        collect_unknown_keys(&value, &known, "", &mut out);
        assert!(out.is_empty(), "unexpected unknown keys: {out:?}");
    }
}
