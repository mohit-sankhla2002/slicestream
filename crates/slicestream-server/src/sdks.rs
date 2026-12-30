//! Embedded polyglot SDK distribution endpoints (`/api/sdks` and
//! `/api/sdks/{lang}/{file}`) and offline CLI export helper.
//!
//! Because every zero-dependency SDK (Python, JavaScript/TypeScript, Java) is
//! compiled directly into the `slicestream-server` binary, any installation on
//! Windows, Linux, macOS, or Docker can serve or extract the exact matching
//! SDK files and live event catalog with zero external package managers.

use std::fs;
use std::path::Path;

use anyhow::Context;
use axum::Json;
use axum::extract::Path as AxumPath;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};

use crate::events::ALL_EVENTS;

pub const PYTHON_SDK_SOURCE: &str =
    include_str!("../../../sdk/python/slicestream_plugin/__init__.py");
pub const JS_SDK_SOURCE: &str = include_str!("../../../sdk/typescript/index.mjs");
pub const TS_SDK_TYPES: &str = include_str!("../../../sdk/typescript/index.d.ts");
pub const JAVA_PLUGIN_SOURCE: &str =
    include_str!("../../../sdk/java/src/main/java/io/slicestream/plugin/SliceStreamPlugin.java");
pub const JAVA_WS_CLIENT_SOURCE: &str = include_str!(
    "../../../sdk/java/src/main/java/io/slicestream/plugin/SliceStreamWebSocketClient.java"
);
pub const JAVA_HMAC_SOURCE: &str =
    include_str!("../../../sdk/java/src/main/java/io/slicestream/plugin/HmacSigner.java");
pub const JAVA_POM_SOURCE: &str = include_str!("../../../sdk/java/pom.xml");

/// `GET /api/sdks`: JSON catalog of all supported lifecycle events, WebSocket
/// endpoints, and direct download URLs for Python, JavaScript/TypeScript, and Java SDKs.
pub async fn list_sdks() -> Response {
    let payload = serde_json::json!({
        "events": ALL_EVENTS,
        "websockets": {
            "gateway": "/api/events/ws",
            "history": "/api/events/history",
            "event_bridge_ws": "/api/plugins/event-bridge/ws",
            "event_bridge_changes": "/api/plugins/event-bridge/changes",
            "event_bridge_sse": "/api/plugins/event-bridge/events",
            "series_stream": "/api/series/{uid}/stream"
        },
        "platforms": [
            "linux (x86_64, aarch64)",
            "macos (arm64, x86_64)",
            "windows (x86_64, aarch64)",
            "docker (linux/amd64, linux/arm64)"
        ],
        "sdks": {
            "python": {
                "runtime": "Python 3.10+ (zero external dependencies)",
                "files": [
                    {
                        "name": "slicestream_plugin.py",
                        "url": "/api/sdks/python/slicestream_plugin.py"
                    }
                ]
            },
            "javascript": {
                "runtime": "Node.js 22+ or modern browsers (zero external dependencies)",
                "files": [
                    {
                        "name": "index.mjs",
                        "url": "/api/sdks/javascript/index.mjs"
                    },
                    {
                        "name": "index.d.ts",
                        "url": "/api/sdks/javascript/index.d.ts"
                    }
                ]
            },
            "java": {
                "runtime": "JDK 11+ (zero external dependencies)",
                "files": [
                    {
                        "name": "SliceStreamPlugin.java",
                        "url": "/api/sdks/java/SliceStreamPlugin.java"
                    },
                    {
                        "name": "SliceStreamWebSocketClient.java",
                        "url": "/api/sdks/java/SliceStreamWebSocketClient.java"
                    },
                    {
                        "name": "HmacSigner.java",
                        "url": "/api/sdks/java/HmacSigner.java"
                    },
                    {
                        "name": "pom.xml",
                        "url": "/api/sdks/java/pom.xml"
                    }
                ]
            }
        }
    });
    let mut res = Json(payload).into_response();
    res.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    res
}

/// `GET /api/sdks/{lang}/{file}`: directly download an embedded SDK file from
/// the running SliceStream server.
pub async fn download_sdk_file(AxumPath((lang, file)): AxumPath<(String, String)>) -> Response {
    let resolved: Option<(&'static str, &'static str)> = match (lang.as_str(), file.as_str()) {
        ("python", "slicestream_plugin.py" | "__init__.py") => {
            Some(("text/x-python; charset=utf-8", PYTHON_SDK_SOURCE))
        }
        ("javascript" | "typescript" | "js" | "ts", "index.mjs") => {
            Some(("text/javascript; charset=utf-8", JS_SDK_SOURCE))
        }
        ("javascript" | "typescript" | "js" | "ts", "index.d.ts") => {
            Some(("text/plain; charset=utf-8", TS_SDK_TYPES))
        }
        ("java", "SliceStreamPlugin.java") => {
            Some(("text/x-java-source; charset=utf-8", JAVA_PLUGIN_SOURCE))
        }
        ("java", "SliceStreamWebSocketClient.java") => {
            Some(("text/x-java-source; charset=utf-8", JAVA_WS_CLIENT_SOURCE))
        }
        ("java", "HmacSigner.java") => {
            Some(("text/x-java-source; charset=utf-8", JAVA_HMAC_SOURCE))
        }
        ("java", "pom.xml") => Some(("application/xml; charset=utf-8", JAVA_POM_SOURCE)),
        _ => None,
    };

    let Some((content_type, body)) = resolved else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "error": format!("unknown SDK file {lang}/{file}; see GET /api/sdks")
            })),
        )
            .into_response();
    };

    let mut res = (StatusCode::OK, body).into_response();
    res.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    res.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    res
}

/// Extract embedded SDK files directly from the `slicestream-server` binary to `out_dir`.
pub fn export_sdks(lang: &str, out_dir: &Path) -> anyhow::Result<Vec<String>> {
    let mut written = Vec::new();
    let want_all = lang.eq_ignore_ascii_case("all");

    let mut write = |rel: &str, content: &str| -> anyhow::Result<()> {
        let dest = out_dir.join(rel);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
        }
        fs::write(&dest, content).with_context(|| format!("writing {}", dest.display()))?;
        written.push(dest.display().to_string());
        Ok(())
    };

    if want_all || lang.eq_ignore_ascii_case("python") {
        write("python/slicestream_plugin/__init__.py", PYTHON_SDK_SOURCE)?;
    }
    if want_all
        || lang.eq_ignore_ascii_case("javascript")
        || lang.eq_ignore_ascii_case("typescript")
        || lang.eq_ignore_ascii_case("js")
        || lang.eq_ignore_ascii_case("ts")
    {
        write("typescript/index.mjs", JS_SDK_SOURCE)?;
        write("typescript/index.d.ts", TS_SDK_TYPES)?;
    }
    if want_all || lang.eq_ignore_ascii_case("java") {
        write(
            "java/src/main/java/io/slicestream/plugin/SliceStreamPlugin.java",
            JAVA_PLUGIN_SOURCE,
        )?;
        write(
            "java/src/main/java/io/slicestream/plugin/SliceStreamWebSocketClient.java",
            JAVA_WS_CLIENT_SOURCE,
        )?;
        write(
            "java/src/main/java/io/slicestream/plugin/HmacSigner.java",
            JAVA_HMAC_SOURCE,
        )?;
        write("java/pom.xml", JAVA_POM_SOURCE)?;
    }

    if written.is_empty() {
        anyhow::bail!("unknown SDK language {lang:?}; expected python, javascript, java, or all");
    }
    Ok(written)
}
