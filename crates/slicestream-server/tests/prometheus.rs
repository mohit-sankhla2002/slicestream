//! `GET /metrics`: Prometheus text exposition served by the full server.

mod support;

use std::collections::{BTreeMap, HashMap};

use support::{TestServer, dicom};

/// One parsed sample line.
#[derive(Debug)]
struct Sample {
    name: String,
    labels: BTreeMap<String, String>,
    value: f64,
}

/// Parse an exposition; panics on any line that is not a comment, blank, or
/// `name{labels} value`. Also checks that every sample's family has `# HELP`
/// and `# TYPE` lines before it and that no family is declared twice.
fn parse(text: &str) -> (Vec<Sample>, HashMap<String, String>) {
    let mut types: HashMap<String, String> = HashMap::new();
    let mut helped: Vec<String> = Vec::new();
    let mut samples = Vec::new();
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let name = rest.split(' ').next().unwrap();
            assert!(valid_name(name), "bad HELP name: {line}");
            assert!(!helped.iter().any(|n| n == name), "duplicate HELP: {line}");
            helped.push(name.to_owned());
            continue;
        }
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').expect("TYPE has a kind");
            assert!(
                ["counter", "gauge", "histogram", "summary", "untyped"].contains(&kind),
                "bad TYPE: {line}"
            );
            assert!(helped.iter().any(|n| n == name), "TYPE before HELP: {line}");
            assert!(
                types.insert(name.to_owned(), kind.to_owned()).is_none(),
                "duplicate TYPE: {line}"
            );
            continue;
        }
        assert!(!line.starts_with('#'), "unknown comment: {line}");
        let s = parse_sample(line);
        let family = family_of(&s.name, &types);
        assert!(types.contains_key(&family), "sample without TYPE: {line}");
        if s.name.ends_with("_total") {
            assert_eq!(types[&family], "counter", "{line}");
        }
        samples.push(s);
    }
    (samples, types)
}

fn family_of(name: &str, types: &HashMap<String, String>) -> String {
    for suffix in ["_bucket", "_sum", "_count"] {
        if let Some(base) = name.strip_suffix(suffix)
            && types.get(base).is_some_and(|t| t == "histogram")
        {
            return base.to_owned();
        }
    }
    name.to_owned()
}

fn valid_name(n: &str) -> bool {
    let mut chars = n.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_' || c == ':')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':')
}

fn parse_sample(line: &str) -> Sample {
    let name_end = line
        .find(['{', ' '])
        .unwrap_or_else(|| panic!("no value: {line}"));
    let name = &line[..name_end];
    assert!(valid_name(name), "bad metric name: {line}");
    let mut labels = BTreeMap::new();
    let mut rest = &line[name_end..];
    if let Some(body) = rest.strip_prefix('{') {
        let mut chars = body.char_indices().peekable();
        let close;
        loop {
            // label name
            let start = chars.peek().map(|(i, _)| *i).expect("label");
            let mut eq = None;
            for (i, c) in chars.by_ref() {
                if c == '=' {
                    eq = Some(i);
                    break;
                }
            }
            let eq = eq.unwrap_or_else(|| panic!("label without '=': {line}"));
            let lname = &body[start..eq];
            assert!(
                valid_name(lname) && !lname.contains(':'),
                "bad label name: {line}"
            );
            assert_eq!(chars.next().map(|(_, c)| c), Some('"'), "unquoted: {line}");
            let mut value = String::new();
            loop {
                match chars.next().map(|(_, c)| c) {
                    Some('\\') => match chars.next().map(|(_, c)| c) {
                        Some('\\') => value.push('\\'),
                        Some('"') => value.push('"'),
                        Some('n') => value.push('\n'),
                        other => panic!("bad escape {other:?}: {line}"),
                    },
                    Some('"') => break,
                    Some('\n') | None => panic!("unterminated label value: {line}"),
                    Some(c) => value.push(c),
                }
            }
            assert!(
                labels.insert(lname.to_owned(), value).is_none(),
                "dup label: {line}"
            );
            match chars.next() {
                Some((_, ',')) => continue,
                Some((i, '}')) => {
                    close = i;
                    break;
                }
                other => panic!("expected ',' or '}}', got {other:?}: {line}"),
            }
        }
        rest = &body[close + 1..];
    }
    let value = rest
        .strip_prefix(' ')
        .unwrap_or_else(|| panic!("no space before value: {line}"));
    assert!(!value.contains(' '), "timestamps are not emitted: {line}");
    let value = match value {
        "+Inf" => f64::INFINITY,
        "-Inf" => f64::NEG_INFINITY,
        "NaN" => f64::NAN,
        v => v.parse().unwrap_or_else(|_| panic!("bad value: {line}")),
    };
    Sample {
        name: name.to_owned(),
        labels,
        value,
    }
}

fn find<'a>(samples: &'a [Sample], name: &str, labels: &[(&str, &str)]) -> Option<&'a Sample> {
    samples.iter().find(|s| {
        s.name == name
            && labels
                .iter()
                .all(|(k, v)| s.labels.get(*k).map(String::as_str) == Some(*v))
    })
}

fn value(samples: &[Sample], name: &str, labels: &[(&str, &str)]) -> f64 {
    find(samples, name, labels)
        .unwrap_or_else(|| panic!("missing {name} {labels:?}"))
        .value
}

/// Histogram invariants: per series, buckets ascend by `le`, counts never
/// decrease, end with `+Inf`, and `+Inf` equals `_count`.
fn check_histograms(samples: &[Sample], types: &HashMap<String, String>) {
    for (family, _) in types.iter().filter(|(_, t)| *t == "histogram") {
        let mut series: BTreeMap<String, Vec<(f64, f64)>> = BTreeMap::new();
        for s in samples
            .iter()
            .filter(|s| s.name == format!("{family}_bucket"))
        {
            let mut key = s.labels.clone();
            let le = key.remove("le").expect("bucket has le");
            let le: f64 = if le == "+Inf" {
                f64::INFINITY
            } else {
                le.parse().unwrap()
            };
            series
                .entry(format!("{key:?}"))
                .or_default()
                .push((le, s.value));
        }
        for (key, buckets) in &series {
            assert!(buckets.windows(2).all(|w| w[0].0 < w[1].0), "{key}");
            assert!(buckets.windows(2).all(|w| w[0].1 <= w[1].1), "{key}");
            let (last_le, last) = *buckets.last().unwrap();
            assert_eq!(last_le, f64::INFINITY, "{key}");
            let count = samples
                .iter()
                .find(|s| s.name == format!("{family}_count") && format!("{:?}", s.labels) == *key)
                .unwrap_or_else(|| panic!("no _count for {key}"));
            assert_eq!(count.value, last, "{key}");
            assert!(
                samples
                    .iter()
                    .any(|s| s.name == format!("{family}_sum") && format!("{:?}", s.labels) == *key),
                "no _sum for {key}"
            );
        }
    }
}

async fn scrape(server: &TestServer) -> (Vec<Sample>, HashMap<String, String>) {
    let r = server.get("/metrics", &[]).await;
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(
        r.header("content-type"),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    assert!(r.header("access-control-allow-origin").is_none());
    let text = r.text();
    let (samples, types) = parse(&text);
    check_histograms(&samples, &types);
    (samples, types)
}

#[tokio::test]
async fn metrics_endpoint_counts_matched_routes() {
    let server = TestServer::start(|c| {
        c.http.cors_allowed_origins = vec!["http://viewer.example".into()];
    })
    .await;
    server.stow(&[dicom(1, 1, 1, 1)]).await;
    for _ in 0..3 {
        assert_eq!(server.get("/api/series", &[]).await.status, 200);
    }
    assert_eq!(server.get("/api/series/9.9.9.9", &[]).await.status, 404);
    assert_eq!(server.get("/api/series/8.8.8.8", &[]).await.status, 404);
    assert_eq!(server.get("/no/such/path", &[]).await.status, 404);

    let (s, types) = scrape(&server).await;
    let get = |route: &str, status: &str| {
        value(
            &s,
            "slicestream_http_requests_total",
            &[("method", "GET"), ("route", route), ("status", status)],
        )
    };
    assert_eq!(get("/api/series", "200"), 3.0);
    // Two different UIDs share one series: the route template, not the path.
    assert_eq!(get("/api/series/{uid}", "404"), 2.0);
    assert_eq!(get("other", "404"), 1.0);
    assert!(
        !s.iter()
            .any(|x| x.labels.get("route").is_some_and(|r| r.contains("9.9.9.9"))),
        "raw path leaked into a label"
    );
    assert_eq!(
        value(
            &s,
            "slicestream_http_requests_total",
            &[
                ("method", "POST"),
                ("route", "/dicom-web/studies"),
                ("status", "200")
            ],
        ),
        1.0
    );
    assert_eq!(
        value(
            &s,
            "slicestream_http_request_duration_seconds_count",
            &[("method", "GET"), ("route", "/api/series")],
        ),
        3.0
    );
    assert_eq!(
        types["slicestream_http_request_duration_seconds"],
        "histogram"
    );
    assert_eq!(types["slicestream_http_requests_total"], "counter");
    // The scrape itself is in flight while it renders.
    assert!(value(&s, "slicestream_http_requests_in_flight", &[]) >= 1.0);
    assert_eq!(value(&s, "slicestream_ws_streams_active", &[]), 0.0);
    assert_eq!(
        value(
            &s,
            "slicestream_build_info",
            &[("version", env!("CARGO_PKG_VERSION"))]
        ),
        1.0
    );
    assert_eq!(
        value(
            &s,
            "slicestream_ingest_instances_total",
            &[("result", "stored")]
        ),
        1.0
    );
    assert!(value(&s, "slicestream_ingest_bytes_total", &[]) > 0.0);
    for name in [
        "slicestream_studies",
        "slicestream_series",
        "slicestream_instances",
        "slicestream_storage_bytes",
    ] {
        assert!(types.get(name).is_some_and(|t| t == "gauge"), "{name}");
    }
    assert_eq!(
        value(
            &s,
            "slicestream_webhook_deliveries_total",
            &[("result", "delivered")]
        ),
        0.0
    );
    #[cfg(target_os = "linux")]
    {
        assert!(value(&s, "process_resident_memory_bytes", &[]) > 0.0);
        assert!(value(&s, "process_open_fds", &[]) > 0.0);
        assert!(value(&s, "process_start_time_seconds", &[]) > 1.0e9);
        assert!(find(&s, "process_cpu_seconds_total", &[]).is_some());
    }

    // A second scrape sees the first one and the counters only grow.
    assert_eq!(server.get("/api/series", &[]).await.status, 200);
    let (s2, _) = scrape(&server).await;
    assert_eq!(
        value(
            &s2,
            "slicestream_http_requests_total",
            &[
                ("method", "GET"),
                ("route", "/api/series"),
                ("status", "200")
            ],
        ),
        4.0
    );
    assert_eq!(
        value(
            &s2,
            "slicestream_http_requests_total",
            &[("method", "GET"), ("route", "/metrics"), ("status", "200")],
        ),
        1.0
    );
    server.stop().await;
}

#[tokio::test]
async fn metrics_storage_counts_follow_ingest() {
    // Without the sampler, storage counts come straight from the index.
    let server = TestServer::start(|c| c.http.metrics_enabled = false).await;
    server
        .stow(&[dicom(1, 1, 1, 1), dicom(1, 1, 1, 2), dicom(1, 1, 2, 1)])
        .await;
    let (s, _) = scrape(&server).await;
    assert_eq!(value(&s, "slicestream_studies", &[]), 1.0);
    assert_eq!(value(&s, "slicestream_series", &[]), 2.0);
    assert_eq!(value(&s, "slicestream_instances", &[]), 3.0);
    assert!(value(&s, "slicestream_storage_bytes", &[]) > 0.0);
    // The console routes are off, `/metrics` is independent of them.
    assert_eq!(server.get("/api/metrics", &[]).await.status, 404);
    server.stop().await;
}

#[tokio::test]
async fn metrics_endpoint_can_be_disabled() {
    let server = TestServer::start(|c| c.metrics.prometheus_enabled = false).await;
    assert_eq!(server.get("/metrics", &[]).await.status, 404);
    server.stop().await;
}

#[tokio::test]
async fn metrics_compression_counters_when_enabled() {
    let server = TestServer::start(|c| c.compression.enabled = true).await;
    let (s, types) = scrape(&server).await;
    for name in [
        "slicestream_compression_frames_total",
        "slicestream_compression_errors_total",
        "slicestream_compression_raw_bytes_total",
        "slicestream_compression_compressed_bytes_total",
    ] {
        assert_eq!(
            types.get(name).map(String::as_str),
            Some("counter"),
            "{name}"
        );
        assert_eq!(value(&s, name, &[]), 0.0, "{name}");
    }
    server.stop().await;
}

#[test]
fn parser_rejects_malformed_lines() {
    for bad in [
        "no_value",
        "m{a=\"x\"}",
        "m{a=x} 1",
        "m{a=\"x} 1",
        "1bad 1",
        "m 1 2 3",
        "m{a=\"\\q\"} 1",
    ] {
        let text = format!("# HELP m h\n# TYPE m gauge\n{bad}\n");
        assert!(
            std::panic::catch_unwind(|| parse(&text)).is_err(),
            "accepted {bad:?}"
        );
    }
    let ok = "# HELP m h\n# TYPE m gauge\nm{a=\"q\\\"\\\\\\n\",b=\"\"} -1.5\n";
    let (s, _) = parse(ok);
    assert_eq!(s[0].labels["a"], "q\"\\\n");
    assert_eq!(s[0].value, -1.5);
}
