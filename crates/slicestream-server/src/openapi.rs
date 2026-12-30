//! OpenAPI 3.1.0 specification (`GET /openapi.json`) describing every HTTP
//! REST, WebSocket, SSE, and DICOMweb (QIDO-RS, WADO-RS, STOW-RS) endpoint.

use axum::Json;
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

/// Return the OpenAPI 3.1.0 document for the slicestream HTTP server.
pub fn openapi_spec() -> Value {
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "slicestream DICOM Server API",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "HTTP, WebSocket, SSE, and DICOMweb (QIDO-RS, WADO-RS, STOW-RS) API for streaming and managing DICOM studies."
        },
        "paths": build_paths(),
        "components": {
            "securitySchemes": {
                "bearerAuth": {
                    "type": "http",
                    "scheme": "bearer",
                    "bearerFormat": "JWT",
                    "description": "Bearer token (OIDC/JWT or static API token via [auth], or legacy [http] stow_token for ingest)."
                }
            },
            "schemas": build_schemas()
        }
    })
}

/// `GET /openapi.json`: serve the OpenAPI 3.1.0 specification as JSON.
pub async fn get_openapi() -> Response {
    Json(openapi_spec()).into_response()
}

fn path_param(name: &str, description: &str) -> Value {
    json!({
        "name": name,
        "in": "path",
        "required": true,
        "description": description,
        "schema": { "type": "string" }
    })
}

fn query_param(name: &str, schema: Value, description: &str) -> Value {
    json!({
        "name": name,
        "in": "query",
        "required": false,
        "description": description,
        "schema": schema
    })
}

fn qido_params() -> Value {
    json!([
        query_param(
            "limit",
            json!({ "type": "integer", "minimum": 1 }),
            "Maximum number of results to return."
        ),
        query_param(
            "offset",
            json!({ "type": "integer", "minimum": 0 }),
            "Number of results to skip."
        ),
        query_param(
            "includefield",
            json!({ "type": "string" }),
            "Additional DICOM attributes to include (or 'all')."
        ),
        query_param(
            "fuzzymatching",
            json!({ "type": "boolean" }),
            "DICOMweb fuzzy matching flag (literal matching only)."
        )
    ])
}

fn render_params() -> Value {
    json!([
        query_param(
            "viewport",
            json!({ "type": "string" }),
            "Target viewport dimensions (vw,vh[,sx,sy,sw,sh])."
        ),
        query_param(
            "window",
            json!({ "type": "string" }),
            "Window center/width override (center,width[,function])."
        ),
        query_param(
            "quality",
            json!({ "type": "integer", "minimum": 1, "maximum": 100 }),
            "Output JPEG quality."
        )
    ])
}

fn rendered_get(summary: &str, mut params: Vec<Value>) -> Value {
    if let Value::Array(extra) = render_params() {
        params.extend(extra);
    }
    json!({
        "tags": ["DICOMweb WADO-RS"],
        "summary": summary,
        "parameters": params,
        "responses": {
            "200": {
                "description": "Rendered image (image/jpeg, image/png) or multipart/related for multi-frame.",
                "content": {
                    "image/jpeg": { "schema": { "type": "string", "format": "binary" } },
                    "image/png": { "schema": { "type": "string", "format": "binary" } },
                    "multipart/related": { "schema": { "type": "string", "format": "binary" } }
                }
            },
            "400": { "description": "Invalid query or frame parameters." },
            "404": { "description": "Target resource or renderable image not found." },
            "406": { "description": "Requested media type not acceptable." }
        }
    })
}

fn json_ok(description: &str, schema: Value) -> Value {
    json!({
        "description": description,
        "content": {
            "application/json": { "schema": schema }
        }
    })
}

fn dicom_json_ok(description: &str) -> Value {
    json!({
        "description": description,
        "content": {
            "application/dicom+json": {
                "schema": {
                    "type": "array",
                    "items": { "type": "object" }
                }
            }
        }
    })
}

fn stow_post(summary: &str, params: Value) -> Value {
    json!({
        "tags": ["DICOMweb STOW-RS"],
        "summary": summary,
        "security": [{}, { "bearerAuth": [] }],
        "parameters": params,
        "requestBody": {
            "required": true,
            "content": {
                "multipart/related": {
                    "schema": { "type": "string", "format": "binary" }
                }
            }
        },
        "responses": {
            "200": dicom_json_ok("All instances stored successfully."),
            "202": dicom_json_ok("Some instances stored; others failed."),
            "400": { "description": "Malformed multipart request." },
            "401": { "description": "Missing or invalid Bearer token." },
            "409": dicom_json_ok("All instances failed to store."),
            "415": { "description": "Unsupported media type." }
        }
    })
}

fn delete_op(tag: &str, summary: &str, params: Value) -> Value {
    json!({
        "tags": [tag],
        "summary": summary,
        "security": [{}, { "bearerAuth": [] }],
        "parameters": params,
        "responses": {
            "200": json_ok("Resource deleted and blobs enqueued for garbage collection.", json!({ "$ref": "#/components/schemas/DeleteResult" })),
            "401": { "description": "Missing or invalid Bearer token." },
            "403": { "description": "Admin role required." },
            "404": { "description": "Target resource not found." }
        }
    })
}

fn build_paths() -> Value {
    let study_p = path_param("study", "StudyInstanceUID");
    let series_p = path_param("series", "SeriesInstanceUID");
    let inst_p = path_param("instance", "SOPInstanceUID");

    let mut merged = serde_json::Map::new();
    if let Value::Object(map) = build_rest_paths() {
        merged.extend(map);
    }
    if let Value::Object(map) = build_dicomweb_paths(study_p, series_p, inst_p) {
        merged.extend(map);
    }
    Value::Object(merged)
}

fn build_rest_paths() -> Value {
    json!({
        "/api/series": {
            "get": {
                "tags": ["Series & Streaming"],
                "summary": "List all indexed image series.",
                "responses": {
                    "200": json_ok(
                        "List of series summaries ordered by UID.",
                        json!({ "type": "array", "items": { "$ref": "#/components/schemas/SeriesSummary" } })
                    )
                }
            }
        },
        "/api/series/{uid}": {
            "get": {
                "tags": ["Series & Streaming"],
                "summary": "Get summary metadata for a single series.",
                "parameters": [path_param("uid", "SeriesInstanceUID")],
                "responses": {
                    "200": json_ok("Series summary.", json!({ "$ref": "#/components/schemas/SeriesSummary" })),
                    "404": { "description": "Series not found." }
                }
            },
            "delete": delete_op(
                "Series & Streaming",
                "Delete a series and all of its instances, pruning an empty parent study and enqueuing affected blobs for GC.",
                json!([path_param("uid", "SeriesInstanceUID")])
            )
        },
        "/api/series/{uid}/archive": {
            "get": {
                "tags": ["Series & Streaming"],
                "summary": "Stream all DICOM instances of a series as a ZIP archive.",
                "security": [{}, { "bearerAuth": [] }],
                "parameters": [
                    path_param("uid", "SeriesInstanceUID"),
                    query_param(
                        "compression",
                        json!({ "type": "string", "enum": ["deflate", "store"] }),
                        "ZIP compression method (default: deflate)."
                    )
                ],
                "responses": {
                    "200": {
                        "description": "Streaming PKZIP / ZIP64 archive of all series DICOM instances.",
                        "content": {
                            "application/zip": {
                                "schema": { "type": "string", "format": "binary" }
                            }
                        }
                    },
                    "400": { "description": "Invalid compression query parameter." },
                    "404": { "description": "Series not found." }
                }
            }
        },
        "/api/series/{uid}/frames/{index}": {
            "get": {
                "tags": ["Series & Streaming"],
                "summary": "Fetch a single frame payload over HTTP.",
                "parameters": [
                    path_param("uid", "SeriesInstanceUID"),
                    {
                        "name": "index",
                        "in": "path",
                        "required": true,
                        "description": "Zero-based slice index in the sorted series stack.",
                        "schema": { "type": "integer", "minimum": 0 }
                    }
                ],
                "responses": {
                    "200": {
                        "description": "Raw or encapsulated frame bytes; metadata JSON in x-slicestream-frame-info header.",
                        "headers": {
                            "x-slicestream-frame-info": {
                                "description": "JSON-encoded FrameInfo metadata.",
                                "schema": { "type": "string" }
                            }
                        },
                        "content": {
                            "application/octet-stream": { "schema": { "type": "string", "format": "binary" } }
                        }
                    },
                    "404": { "description": "Series or frame index not found." }
                }
            }
        },
        "/api/series/{uid}/stream": {
            "get": {
                "tags": ["Series & Streaming"],
                "summary": "WebSocket endpoint for scroll-ordered (and optional progressive HTJ2K) frame streaming.",
                "parameters": [
                    path_param("uid", "SeriesInstanceUID"),
                    query_param("progressive", json!({ "type": "string", "enum": ["htj2k"] }), "Set to 'htj2k' for progressive HTJ2K streaming."),
                    query_param("flow", json!({ "type": "string", "enum": ["credit"] }), "Set to 'credit' for client-acknowledged credit-based flow control on the plain stream (mutually exclusive with progressive=htj2k).")
                ],
                "responses": {
                    "101": { "description": "WebSocket upgrade accepted." },
                    "400": { "description": "Invalid progressive or flow parameter, or HTJ2K disabled." },
                    "403": { "description": "WebSocket origin not allowed." },
                    "404": { "description": "Series not found." }
                }
            }
        },
        "/api/studies": {
            "get": {
                "tags": ["Studies"],
                "summary": "List studies with stability status and aggregates.",
                "parameters": [
                    query_param("stable", json!({ "type": "boolean" }), "Filter by stability status."),
                    query_param("limit", json!({ "type": "integer", "minimum": 1, "maximum": 1000 }), "Page size (default 100)."),
                    query_param("offset", json!({ "type": "integer", "minimum": 0 }), "Page offset (default 0).")
                ],
                "responses": {
                    "200": json_ok(
                        "List of study status rows.",
                        json!({ "type": "array", "items": { "$ref": "#/components/schemas/StudyStatusRow" } })
                    )
                }
            }
        },
        "/api/studies/{uid}": {
            "get": {
                "tags": ["Studies"],
                "summary": "Get stability status and aggregates for one study.",
                "parameters": [path_param("uid", "StudyInstanceUID")],
                "responses": {
                    "200": json_ok("Study status row.", json!({ "$ref": "#/components/schemas/StudyStatusRow" })),
                    "404": { "description": "Study not found." }
                }
            },
            "delete": delete_op(
                "Studies",
                "Delete a study and all of its series and instances, enqueuing affected blobs for GC.",
                json!([path_param("uid", "StudyInstanceUID")])
            )
        },
        "/api/studies/{uid}/archive": {
            "get": {
                "tags": ["Studies"],
                "summary": "Stream all DICOM instances of a study as a ZIP archive.",
                "security": [{}, { "bearerAuth": [] }],
                "parameters": [
                    path_param("uid", "StudyInstanceUID"),
                    query_param(
                        "compression",
                        json!({ "type": "string", "enum": ["deflate", "store"] }),
                        "ZIP compression method (default: deflate)."
                    )
                ],
                "responses": {
                    "200": {
                        "description": "Streaming PKZIP / ZIP64 archive of all study DICOM instances.",
                        "content": {
                            "application/zip": {
                                "schema": { "type": "string", "format": "binary" }
                            }
                        }
                    },
                    "400": { "description": "Invalid compression query parameter." },
                    "404": { "description": "Study not found." }
                }
            }
        },
        "/api/studies/{study}/anonymize": {
            "post": {
                "tags": ["Studies"],
                "summary": "Create a DICOM PS3.15 anonymized copy of a study with deterministic per-job UIDs.",
                "security": [{}, { "bearerAuth": [] }],
                "parameters": [path_param("study", "Source StudyInstanceUID")],
                "requestBody": {
                    "required": false,
                    "content": {
                        "application/json": {
                            "schema": { "$ref": "#/components/schemas/AnonymizeOptions" }
                        }
                    }
                },
                "responses": {
                    "201": json_ok("Anonymized study created.", json!({ "$ref": "#/components/schemas/StudyTransformResponse" })),
                    "400": json_ok("Invalid anonymization options or tag specifier.", json!({ "$ref": "#/components/schemas/ErrorResponse" })),
                    "401": { "description": "Missing or invalid Bearer token." },
                    "403": { "description": "Writer or admin role required." },
                    "404": json_ok("Source study not found.", json!({ "$ref": "#/components/schemas/ErrorResponse" }))
                }
            }
        },
        "/api/studies/{study}/modify": {
            "post": {
                "tags": ["Studies"],
                "summary": "Create a copy-on-write modified copy of a study with fresh UIDs.",
                "security": [{}, { "bearerAuth": [] }],
                "parameters": [path_param("study", "Source StudyInstanceUID")],
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": { "$ref": "#/components/schemas/ModifyRequest" }
                        }
                    }
                },
                "responses": {
                    "201": json_ok("Modified study created.", json!({ "$ref": "#/components/schemas/StudyTransformResponse" })),
                    "400": json_ok("Invalid modify payload or tag specifier.", json!({ "$ref": "#/components/schemas/ErrorResponse" })),
                    "401": { "description": "Missing or invalid Bearer token." },
                    "403": { "description": "Writer or admin role required." },
                    "404": json_ok("Source study not found.", json!({ "$ref": "#/components/schemas/ErrorResponse" }))
                }
            }
        },
        "/api/events/studies": {
            "get": {
                "tags": ["Studies"],
                "summary": "Server-Sent Events stream of study stability transitions (event: study_stable).",
                "responses": {
                    "200": {
                        "description": "SSE stream emitting StudyStableEvent JSON payloads.",
                        "content": {
                            "text/event-stream": { "schema": { "type": "string" } }
                        }
                    }
                }
            }
        },
        "/api/events/ws": {
            "get": {
                "tags": ["Events & WebSockets"],
                "summary": "Full-duplex WebSocket gateway for all 11 real-time SliceStream lifecycle events (with ?since= replay and live subscribe) plus full-access RBAC-enforced API RPC (op: request).",
                "security": [{}, { "bearerAuth": [] }],
                "parameters": [
                    query_param("since", json!({ "type": "integer", "minimum": 0 }), "Replay buffered events strictly after this sequence number on connect."),
                    query_param("events", json!({ "type": "string" }), "Comma-separated list of event names to subscribe to (default: all)."),
                    query_param("study_uid", json!({ "type": "string" }), "Filter events to a single StudyInstanceUID."),
                    query_param("access_token", json!({ "type": "string" }), "Bearer token query parameter for browser WebSocket clients when [auth] is enabled.")
                ],
                "responses": {
                    "101": { "description": "WebSocket upgrade accepted." },
                    "401": { "description": "Missing or invalid Bearer token when [auth] is enabled." }
                }
            }
        },
        "/api/events/history": {
            "get": {
                "tags": ["Events & WebSockets"],
                "summary": "Query buffered SliceStream lifecycle events with sequence pagination and event/study filtering.",
                "security": [{}, { "bearerAuth": [] }],
                "parameters": [
                    query_param("since", json!({ "type": "integer", "minimum": 0 }), "Return events strictly after this sequence number (default 0)."),
                    query_param("limit", json!({ "type": "integer", "minimum": 1, "maximum": 1000 }), "Maximum events to return (default 100)."),
                    query_param("event", json!({ "type": "string" }), "Optional comma-separated event filter."),
                    query_param("study_uid", json!({ "type": "string" }), "Optional StudyInstanceUID filter.")
                ],
                "responses": {
                    "200": json_ok(
                        "Buffered SliceStream events.",
                        json!({
                            "type": "object",
                            "required": ["events", "done", "last"],
                            "properties": {
                                "events": { "type": "array", "items": { "$ref": "#/components/schemas/ServerEvent" } },
                                "done": { "type": "boolean" },
                                "last": { "type": "integer", "minimum": 0 }
                            }
                        })
                    )
                }
            }
        },
        "/api/sdks": {
            "get": {
                "tags": ["Plugins"],
                "summary": "List all 11 lifecycle events, WebSocket endpoints, and direct download URLs for the embedded zero-dependency Python, JavaScript/TypeScript, and Java SDKs.",
                "security": [{}, { "bearerAuth": [] }],
                "responses": {
                    "200": json_ok("Embedded SDK catalog and WebSocket endpoint directory.", json!({ "type": "object" }))
                }
            }
        },
        "/api/sdks/{lang}/{file}": {
            "get": {
                "tags": ["Plugins"],
                "summary": "Download an embedded SliceStream SDK source file (python, javascript, or java) directly from the server.",
                "security": [{}, { "bearerAuth": [] }],
                "parameters": [
                    path_param("lang", "SDK language: python, javascript, or java."),
                    path_param("file", "SDK filename listed by GET /api/sdks.")
                ],
                "responses": {
                    "200": { "description": "Raw SDK source file." },
                    "404": { "description": "Unknown SDK language or filename." }
                }
            }
        },
        "/api/instances": {
            "post": {
                "tags": ["Ingest"],
                "summary": "Ingest a single DICOM Part-10 instance.",
                "security": [{}, { "bearerAuth": [] }],
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/dicom": { "schema": { "type": "string", "format": "binary" } }
                    }
                },
                "responses": {
                    "200": json_ok("Instance ingested.", json!({ "$ref": "#/components/schemas/IngestInstanceResponse" })),
                    "400": json_ok("Invalid DICOM dataset.", json!({ "$ref": "#/components/schemas/ErrorResponse" })),
                    "401": { "description": "Missing or invalid Bearer token." },
                    "413": json_ok("Instance exceeds max_instance_bytes.", json!({ "$ref": "#/components/schemas/ErrorResponse" })),
                    "415": { "description": "Content-Type must be application/dicom." }
                }
            }
        },
        "/api/instances/{sop}": {
            "delete": delete_op(
                "Studies",
                "Delete a single instance, pruning empty parent series/study rows and enqueuing affected blobs for GC.",
                json!([path_param("sop", "SOPInstanceUID")])
            )
        },
        "/api/archives": {
            "post": {
                "tags": ["Archives"],
                "summary": "Upload a DICOM archive (.zip, .tar, .tar.gz, .rar) or NIfTI volume for asynchronous ingest.",
                "security": [{}, { "bearerAuth": [] }],
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/octet-stream": { "schema": { "type": "string", "format": "binary" } }
                    }
                },
                "responses": {
                    "202": json_ok("Archive upload queued.", json!({ "type": "object" })),
                    "401": { "description": "Missing or invalid Bearer token." },
                    "429": { "description": "Archive upload queue is full." },
                    "507": { "description": "Insufficient free disk space." }
                }
            }
        },
        "/api/archives/{job}": {
            "get": {
                "tags": ["Archives"],
                "summary": "Poll progress and results for an archive ingest job.",
                "parameters": [path_param("job", "Archive job identifier.")],
                "responses": {
                    "200": json_ok("Archive job status.", json!({ "$ref": "#/components/schemas/ArchiveJobView" })),
                    "404": { "description": "Archive job not found or expired." }
                }
            }
        },
        "/api/metrics": {
            "get": {
                "tags": ["Console"],
                "summary": "Latest process, storage, ingest, and connection metrics snapshot.",
                "responses": {
                    "200": json_ok("Latest metrics snapshot.", json!({ "$ref": "#/components/schemas/MetricsSnapshot" })),
                    "503": { "description": "Metrics sampler has not produced its first sample yet." }
                }
            }
        },
        "/api/metrics/history": {
            "get": {
                "tags": ["Console"],
                "summary": "Ring buffer of up to 300 recent metrics samples, oldest first.",
                "responses": {
                    "200": json_ok(
                        "Metrics sample history.",
                        json!({ "type": "array", "items": { "$ref": "#/components/schemas/MetricsSample" } })
                    )
                }
            }
        },
        "/api/console/series": {
            "get": {
                "tags": ["Console"],
                "summary": "List every indexed series with study and patient context for the admin console.",
                "responses": {
                    "200": json_ok("Console series rows.", json!({ "type": "array", "items": { "type": "object" } }))
                }
            }
        },
        "/api/plugins": {
            "get": {
                "tags": ["Plugins"],
                "summary": "List loaded plugins, active hooks, and execution counters.",
                "security": [{}, { "bearerAuth": [] }],
                "responses": {
                    "200": json_ok(
                        "Loaded plugin summaries (internal URLs and secrets omitted).",
                        json!({ "type": "array", "items": { "$ref": "#/components/schemas/PluginSummary" } })
                    ),
                    "401": { "description": "Missing or invalid Bearer token when [auth] is enabled." }
                }
            }
        },
        "/api/plugins/{name}/health": {
            "parameters": [
                path_param("name", "Registered plugin name.")
            ],
            "get": {
                "tags": ["Plugins"],
                "summary": "Check live health status of a loaded plugin (http, exec, or wasm).",
                "security": [{}, { "bearerAuth": [] }],
                "responses": {
                    "200": json_ok(
                        "Plugin is healthy or degraded.",
                        json!({ "$ref": "#/components/schemas/PluginHealth" })
                    ),
                    "401": { "description": "Missing or invalid Bearer token when [auth] is enabled." },
                    "404": { "description": "Plugin not found." },
                    "503": json_ok(
                        "Plugin is unhealthy.",
                        json!({ "$ref": "#/components/schemas/PluginHealth" })
                    )
                }
            }
        },
        "/api/plugins/{name}/{path}": {
            "parameters": [
                path_param("name", "Registered plugin name."),
                path_param("path", "Subpath forwarded to the plugin's HTTP handler.")
            ],
            "get": {
                "tags": ["Plugins"],
                "summary": "Forward a GET request to a registered plugin's HTTP hook.",
                "security": [{}, { "bearerAuth": [] }],
                "responses": {
                    "200": { "description": "Response returned by the plugin." },
                    "401": { "description": "Missing or invalid Bearer token when [auth] is enabled." },
                    "404": { "description": "Plugin not found or does not expose the http hook." },
                    "502": { "description": "Plugin upstream error." },
                    "504": { "description": "Plugin request timed out." }
                }
            },
            "post": {
                "tags": ["Plugins"],
                "summary": "Forward a POST request to a registered plugin's HTTP hook.",
                "security": [{}, { "bearerAuth": [] }],
                "responses": {
                    "200": { "description": "Response returned by the plugin." },
                    "401": { "description": "Missing or invalid Bearer token when [auth] is enabled." },
                    "403": { "description": "Admin role required for mutating plugin requests when [auth] is enabled." },
                    "404": { "description": "Plugin not found or does not expose the http hook." },
                    "413": { "description": "Request body exceeds plugin forwarding limit." },
                    "502": { "description": "Plugin upstream error." },
                    "504": { "description": "Plugin request timed out." }
                }
            }
        },
        "/api/routing/jobs": {
            "get": {
                "tags": ["Routing & Peers"],
                "summary": "List recent auto-routing jobs ordered newest first.",
                "security": [{}, { "bearerAuth": [] }],
                "parameters": [
                    query_param("status", json!({ "type": "string", "enum": ["pending", "running", "completed", "failed"] }), "Filter jobs by status."),
                    query_param("limit", json!({ "type": "integer", "minimum": 1, "maximum": 500 }), "Page size (default 50)."),
                    query_param("offset", json!({ "type": "integer", "minimum": 0 }), "Page offset (default 0).")
                ],
                "responses": {
                    "200": json_ok(
                        "List of routing job records.",
                        json!({ "type": "array", "items": { "$ref": "#/components/schemas/RoutingJobRow" } })
                    )
                }
            }
        },
        "/api/peers/{ae_title}/echo": {
            "post": {
                "tags": ["Routing & Peers"],
                "summary": "Verify connectivity to a configured DIMSE peer using C-ECHO SCU.",
                "security": [{}, { "bearerAuth": [] }],
                "parameters": [path_param("ae_title", "Configured peer AE Title from [[dimse.move_destinations]].")],
                "responses": {
                    "200": json_ok("C-ECHO succeeded.", json!({ "$ref": "#/components/schemas/PeerEchoResponse" })),
                    "404": json_ok("Peer AE Title is not configured.", json!({ "$ref": "#/components/schemas/ErrorResponse" })),
                    "502": json_ok("C-ECHO failed or peer unreachable.", json!({ "$ref": "#/components/schemas/ErrorResponse" }))
                }
            }
        },
        "/api/peers/{ae_title}/store": {
            "post": {
                "tags": ["Routing & Peers"],
                "summary": "Push stored DICOM instances to a configured DIMSE peer using C-STORE SCU.",
                "security": [{}, { "bearerAuth": [] }],
                "parameters": [path_param("ae_title", "Configured peer AE Title from [[dimse.move_destinations]].")],
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": { "$ref": "#/components/schemas/PeerStoreRequest" }
                        }
                    }
                },
                "responses": {
                    "200": json_ok("All matching instances stored on peer.", json!({ "$ref": "#/components/schemas/PeerStoreResponse" })),
                    "400": json_ok("Missing studyUid, seriesUid, and sopUid.", json!({ "$ref": "#/components/schemas/ErrorResponse" })),
                    "404": json_ok("Peer not configured or no matching instances found.", json!({ "$ref": "#/components/schemas/ErrorResponse" })),
                    "502": json_ok("C-STORE failed or one or more sub-operations failed.", json!({ "$ref": "#/components/schemas/PeerStoreResponse" }))
                }
            }
        },
        "/healthz": {
            "get": {
                "tags": ["Health"],
                "summary": "Liveness probe.",
                "responses": {
                    "200": json_ok(
                        "Server process is alive.",
                        json!({
                            "type": "object",
                            "required": ["status"],
                            "properties": {
                                "status": { "type": "string", "enum": ["ok"] }
                            }
                        })
                    )
                }
            }
        },
        "/readyz": {
            "get": {
                "tags": ["Health"],
                "summary": "Readiness probe checking storage index availability.",
                "responses": {
                    "200": json_ok(
                        "Server is ready to serve requests.",
                        json!({
                            "type": "object",
                            "required": ["status"],
                            "properties": {
                                "status": { "type": "string", "enum": ["ready"] }
                            }
                        })
                    ),
                    "503": json_ok(
                        "Storage index is unavailable.",
                        json!({
                            "type": "object",
                            "required": ["status"],
                            "properties": {
                                "status": { "type": "string", "enum": ["unavailable"] }
                            }
                        })
                    )
                }
            }
        },
        "/metrics": {
            "get": {
                "tags": ["Console"],
                "summary": "Prometheus text exposition metrics (format 0.0.4).",
                "security": [{}, { "bearerAuth": [] }],
                "responses": {
                    "200": {
                        "description": "Prometheus metrics in text exposition format 0.0.4.",
                        "content": {
                            "text/plain; version=0.0.4; charset=utf-8": {
                                "schema": { "type": "string" }
                            }
                        }
                    },
                    "401": { "description": "Missing or invalid Bearer token when [auth] and [metrics] prometheus_require_auth are enabled." },
                    "403": { "description": "Admin role required when [auth] and [metrics] prometheus_require_auth are enabled." },
                    "404": { "description": "Prometheus metrics disabled ([metrics] prometheus_enabled = false)." }
                }
            }
        },
        "/openapi.json": {
            "get": {
                "tags": ["Integrations"],
                "summary": "Retrieve the OpenAPI 3.1.0 specification.",
                "responses": {
                    "200": json_ok("OpenAPI 3.1.0 JSON document.", json!({ "type": "object" }))
                }
            }
        }
    })
}

fn build_dicomweb_paths(study_p: Value, series_p: Value, inst_p: Value) -> Value {
    json!({
        "/dicom-web/studies": {
            "get": {
                "tags": ["DICOMweb QIDO-RS"],
                "summary": "QIDO-RS search for studies.",
                "parameters": qido_params(),
                "responses": { "200": dicom_json_ok("Matching studies in DICOM+JSON.") }
            },
            "post": stow_post("STOW-RS store instances across studies.", json!([]))
        },
        "/dicom-web/series": {
            "get": {
                "tags": ["DICOMweb QIDO-RS"],
                "summary": "QIDO-RS search for all series.",
                "parameters": qido_params(),
                "responses": { "200": dicom_json_ok("Matching series in DICOM+JSON.") }
            }
        },
        "/dicom-web/instances": {
            "get": {
                "tags": ["DICOMweb QIDO-RS"],
                "summary": "QIDO-RS search for all instances.",
                "parameters": qido_params(),
                "responses": { "200": dicom_json_ok("Matching instances in DICOM+JSON.") }
            }
        },
        "/dicom-web/studies/{study}/series": {
            "get": {
                "tags": ["DICOMweb QIDO-RS"],
                "summary": "QIDO-RS search for series in a study.",
                "parameters": [study_p.clone()],
                "responses": { "200": dicom_json_ok("Matching series in DICOM+JSON.") }
            }
        },
        "/dicom-web/studies/{study}/instances": {
            "get": {
                "tags": ["DICOMweb QIDO-RS"],
                "summary": "QIDO-RS search for instances in a study.",
                "parameters": [study_p.clone()],
                "responses": { "200": dicom_json_ok("Matching instances in DICOM+JSON.") }
            }
        },
        "/dicom-web/studies/{study}/series/{series}/instances": {
            "get": {
                "tags": ["DICOMweb QIDO-RS"],
                "summary": "QIDO-RS search for instances in a series.",
                "parameters": [study_p.clone(), series_p.clone()],
                "responses": { "200": dicom_json_ok("Matching instances in DICOM+JSON.") }
            }
        },
        "/dicom-web/studies/{study}/metadata": {
            "get": {
                "tags": ["DICOMweb WADO-RS"],
                "summary": "WADO-RS retrieve study metadata.",
                "parameters": [study_p.clone()],
                "responses": {
                    "200": dicom_json_ok("Study metadata in DICOM+JSON."),
                    "404": { "description": "Study not found." }
                }
            }
        },
        "/dicom-web/studies/{study}/series/{series}/metadata": {
            "get": {
                "tags": ["DICOMweb WADO-RS"],
                "summary": "WADO-RS retrieve series metadata.",
                "parameters": [study_p.clone(), series_p.clone()],
                "responses": {
                    "200": dicom_json_ok("Series metadata in DICOM+JSON."),
                    "404": { "description": "Series not found." }
                }
            }
        },
        "/dicom-web/studies/{study}/series/{series}/instances/{instance}/metadata": {
            "get": {
                "tags": ["DICOMweb WADO-RS"],
                "summary": "WADO-RS retrieve instance metadata.",
                "parameters": [study_p.clone(), series_p.clone(), inst_p.clone()],
                "responses": {
                    "200": dicom_json_ok("Instance metadata in DICOM+JSON."),
                    "404": { "description": "Instance not found." }
                }
            }
        },
        "/dicom-web/studies/{study}": {
            "get": {
                "tags": ["DICOMweb WADO-RS"],
                "summary": "WADO-RS retrieve all instances of a study.",
                "parameters": [study_p.clone()],
                "responses": {
                    "200": {
                        "description": "Multipart DICOM instances.",
                        "content": { "multipart/related": { "schema": { "type": "string", "format": "binary" } } }
                    },
                    "404": { "description": "Study not found." }
                }
            },
            "post": stow_post("STOW-RS store instances into a specific study.", json!([study_p.clone()])),
            "delete": delete_op(
                "DICOMweb",
                "Delete a study and all of its series and instances.",
                json!([study_p.clone()])
            )
        },
        "/dicom-web/studies/{study}/series/{series}": {
            "get": {
                "tags": ["DICOMweb WADO-RS"],
                "summary": "WADO-RS retrieve all instances of a series.",
                "parameters": [study_p.clone(), series_p.clone()],
                "responses": {
                    "200": {
                        "description": "Multipart DICOM instances.",
                        "content": { "multipart/related": { "schema": { "type": "string", "format": "binary" } } }
                    },
                    "404": { "description": "Series not found." }
                }
            },
            "delete": delete_op(
                "DICOMweb",
                "Delete a series belonging to a study, pruning the study if empty.",
                json!([study_p.clone(), series_p.clone()])
            )
        },
        "/dicom-web/studies/{study}/series/{series}/instances/{instance}": {
            "get": {
                "tags": ["DICOMweb WADO-RS"],
                "summary": "WADO-RS retrieve a single DICOM instance.",
                "parameters": [study_p.clone(), series_p.clone(), inst_p.clone()],
                "responses": {
                    "200": {
                        "description": "DICOM Part-10 object or multipart/related.",
                        "content": {
                            "application/dicom": { "schema": { "type": "string", "format": "binary" } },
                            "multipart/related": { "schema": { "type": "string", "format": "binary" } }
                        }
                    },
                    "404": { "description": "Instance not found." }
                }
            },
            "delete": delete_op(
                "DICOMweb",
                "Delete a single instance belonging to a study and series, pruning empty parent rows.",
                json!([study_p.clone(), series_p.clone(), inst_p.clone()])
            )
        },
        "/dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{list}": {
            "get": {
                "tags": ["DICOMweb WADO-RS"],
                "summary": "WADO-RS retrieve one or more frames (1-based comma-separated frame list).",
                "parameters": [
                    study_p.clone(),
                    series_p.clone(),
                    inst_p.clone(),
                    path_param("list", "1-based comma-separated frame numbers.")
                ],
                "responses": {
                    "200": {
                        "description": "Frame pixel data or multipart/related frames.",
                        "content": {
                            "multipart/related": { "schema": { "type": "string", "format": "binary" } },
                            "application/octet-stream": { "schema": { "type": "string", "format": "binary" } }
                        }
                    },
                    "400": { "description": "Invalid frame list." },
                    "404": { "description": "Instance or frame not found." }
                }
            }
        },
        "/dicom-web/studies/{study}/series/{series}/instances/{instance}/bulk/{path}": {
            "get": {
                "tags": ["DICOMweb WADO-RS"],
                "summary": "WADO-RS retrieve bulk data at a DICOM tag path.",
                "parameters": [
                    study_p.clone(),
                    series_p.clone(),
                    inst_p.clone(),
                    path_param("path", "Tag path within the instance dataset.")
                ],
                "responses": {
                    "200": {
                        "description": "Raw bulk data bytes.",
                        "content": { "application/octet-stream": { "schema": { "type": "string", "format": "binary" } } }
                    },
                    "404": { "description": "Instance or bulk data path not found." }
                }
            }
        },
        "/dicom-web/studies/{study}/rendered": {
            "get": rendered_get("WADO-RS rendered representative frame of a study.", vec![study_p.clone()])
        },
        "/dicom-web/studies/{study}/thumbnail": {
            "get": rendered_get("WADO-RS 128px thumbnail of a study.", vec![study_p.clone()])
        },
        "/dicom-web/studies/{study}/series/{series}/rendered": {
            "get": rendered_get("WADO-RS rendered representative frame of a series.", vec![study_p.clone(), series_p.clone()])
        },
        "/dicom-web/studies/{study}/series/{series}/thumbnail": {
            "get": rendered_get("WADO-RS 128px thumbnail of a series.", vec![study_p.clone(), series_p.clone()])
        },
        "/dicom-web/studies/{study}/series/{series}/instances/{instance}/rendered": {
            "get": rendered_get("WADO-RS rendered instance.", vec![study_p.clone(), series_p.clone(), inst_p.clone()])
        },
        "/dicom-web/studies/{study}/series/{series}/instances/{instance}/thumbnail": {
            "get": rendered_get("WADO-RS 128px thumbnail of an instance.", vec![study_p.clone(), series_p.clone(), inst_p.clone()])
        },
        "/dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{list}/rendered": {
            "get": rendered_get(
                "WADO-RS rendered frames.",
                vec![study_p.clone(), series_p.clone(), inst_p.clone(), path_param("list", "1-based comma-separated frame numbers.")]
            )
        },
        "/dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{frame}/thumbnail": {
            "get": rendered_get(
                "WADO-RS 128px thumbnail of a single frame.",
                vec![study_p, series_p, inst_p, path_param("frame", "1-based frame number.")]
            )
        }
    })
}

fn build_schemas() -> Value {
    json!({
        "FrameInfo": {
            "type": "object",
            "required": [
                "rows", "columns", "bitsAllocated", "bitsStored",
                "samplesPerPixel", "pixelRepresentation",
                "photometricInterpretation", "transferSyntax",
                "rescaleSlope", "rescaleIntercept"
            ],
            "properties": {
                "rows": { "type": "integer", "minimum": 0 },
                "columns": { "type": "integer", "minimum": 0 },
                "bitsAllocated": { "type": "integer", "minimum": 0 },
                "bitsStored": { "type": "integer", "minimum": 0 },
                "samplesPerPixel": { "type": "integer", "minimum": 0 },
                "pixelRepresentation": { "type": "integer", "minimum": 0 },
                "photometricInterpretation": { "type": "string" },
                "transferSyntax": { "type": "string" },
                "rescaleSlope": { "type": "number" },
                "rescaleIntercept": { "type": "number" },
                "windowCenter": { "type": ["number", "null"] },
                "windowWidth": { "type": ["number", "null"] }
            }
        },
        "SeriesSummary": {
            "type": "object",
            "required": ["uid", "sliceCount", "first"],
            "properties": {
                "uid": { "type": "string" },
                "description": { "type": ["string", "null"] },
                "modality": { "type": ["string", "null"] },
                "sliceCount": { "type": "integer", "minimum": 0 },
                "first": { "$ref": "#/components/schemas/FrameInfo" }
            }
        },
        "StudyStatusRow": {
            "type": "object",
            "required": [
                "study_uid", "patient_id", "series_count", "instance_count",
                "size_bytes", "stable", "created_at", "updated_at"
            ],
            "properties": {
                "study_uid": { "type": "string" },
                "patient_id": { "type": "string" },
                "patient_name": { "type": ["string", "null"] },
                "study_date": { "type": ["string", "null"] },
                "study_description": { "type": ["string", "null"] },
                "series_count": { "type": "integer" },
                "instance_count": { "type": "integer" },
                "size_bytes": { "type": "integer" },
                "stable": { "type": "boolean" },
                "stable_at": { "type": ["string", "null"] },
                "created_at": { "type": "string" },
                "updated_at": { "type": "string" }
            }
        },
        "StudyStableEvent": {
            "type": "object",
            "required": [
                "study_instance_uid", "patient_id",
                "series_count", "instance_count", "stable_at"
            ],
            "properties": {
                "study_instance_uid": { "type": "string" },
                "patient_id": { "type": "string" },
                "patient_name": { "type": ["string", "null"] },
                "study_date": { "type": ["string", "null"] },
                "study_description": { "type": ["string", "null"] },
                "series_count": { "type": "integer" },
                "instance_count": { "type": "integer" },
                "stable_at": { "type": "string" }
            }
        },
        "StoredEvent": {
            "type": "object",
            "required": ["series_instance_uid", "sop_instance_uid"],
            "properties": {
                "series_instance_uid": { "type": "string" },
                "sop_instance_uid": { "type": "string" }
            }
        },
        "DeleteResult": {
            "type": "object",
            "required": [
                "deleted_instances", "deleted_series", "deleted_studies",
                "study_uids", "series_uids", "sop_uids", "blobs_enqueued"
            ],
            "properties": {
                "deleted_instances": { "type": "integer", "minimum": 0 },
                "deleted_series": { "type": "integer", "minimum": 0 },
                "deleted_studies": { "type": "integer", "minimum": 0 },
                "study_uids": { "type": "array", "items": { "type": "string" } },
                "series_uids": { "type": "array", "items": { "type": "string" } },
                "sop_uids": { "type": "array", "items": { "type": "string" } },
                "blobs_enqueued": { "type": "integer", "minimum": 0 }
            }
        },
        "DeletedEvent": {
            "type": "object",
            "required": [
                "scope", "deleted_instances", "deleted_series", "deleted_studies",
                "study_uids", "series_uids", "sop_uids"
            ],
            "properties": {
                "scope": { "type": "string", "enum": ["study", "series", "instance"] },
                "study_uid": { "type": ["string", "null"] },
                "series_uid": { "type": ["string", "null"] },
                "sop_uid": { "type": ["string", "null"] },
                "deleted_instances": { "type": "integer", "minimum": 0 },
                "deleted_series": { "type": "integer", "minimum": 0 },
                "deleted_studies": { "type": "integer", "minimum": 0 },
                "study_uids": { "type": "array", "items": { "type": "string" } },
                "series_uids": { "type": "array", "items": { "type": "string" } },
                "sop_uids": { "type": "array", "items": { "type": "string" } }
            }
        },
        "WebhookEnvelope": {
            "type": "object",
            "required": ["id", "event", "timestamp", "data"],
            "properties": {
                "id": { "type": "string", "pattern": "^[0-9a-f]{32}$" },
                "event": {
                    "type": "string",
                    "enum": [
                        "instance.stored",
                        "study.stable",
                        "study.deleted",
                        "series.deleted",
                        "instance.deleted"
                    ]
                },
                "timestamp": { "type": "integer", "minimum": 0 },
                "data": {
                    "oneOf": [
                        { "$ref": "#/components/schemas/StoredEvent" },
                        { "$ref": "#/components/schemas/StudyStableEvent" },
                        { "$ref": "#/components/schemas/DeletedEvent" }
                    ]
                }
            }
        },
        "IngestInstanceResponse": {
            "type": "object",
            "required": ["status", "sopInstanceUid", "seriesInstanceUid", "studyInstanceUid"],
            "properties": {
                "status": { "type": "string", "enum": ["stored", "duplicate", "replaced"] },
                "sopInstanceUid": { "type": "string" },
                "seriesInstanceUid": { "type": "string" },
                "studyInstanceUid": { "type": "string" }
            }
        },
        "ArchiveJobView": {
            "type": "object",
            "required": ["job", "upload_id", "name", "status", "counts", "bytes_expanded", "entries_seen", "entries", "patients", "nifti"],
            "properties": {
                "job": { "type": "string" },
                "upload_id": { "type": "integer" },
                "name": { "type": "string" },
                "status": { "type": "string" },
                "reason": { "type": ["string", "null"] },
                "counts": { "type": "object" },
                "bytes_expanded": { "type": "integer" },
                "entries_seen": { "type": "integer" },
                "entries": { "type": "array", "items": { "type": "object" } },
                "patients": { "type": "array", "items": { "type": "object" } },
                "nifti": { "type": "object" }
            }
        },
        "MetricsSample": {
            "type": "object",
            "required": ["sampled_at_ms", "uptime_secs", "process", "storage", "ingest", "connections"],
            "properties": {
                "sampled_at_ms": { "type": "integer" },
                "uptime_secs": { "type": "integer" },
                "process": { "type": "object" },
                "storage": { "type": "object" },
                "ingest": { "type": "object" },
                "connections": { "type": "object" }
            }
        },
        "MetricsSnapshot": {
            "type": "object",
            "required": ["pid", "version", "http_addr", "sampled_at_ms", "uptime_secs", "process", "storage", "ingest", "connections"],
            "properties": {
                "pid": { "type": "integer" },
                "version": { "type": "string" },
                "http_addr": { "type": "string" },
                "dimse_addr": { "type": ["string", "null"] },
                "sampled_at_ms": { "type": "integer" },
                "uptime_secs": { "type": "integer" },
                "process": { "type": "object" },
                "storage": { "type": "object" },
                "ingest": { "type": "object" },
                "connections": { "type": "object" }
            }
        },
        "PluginStatsSnapshot": {
            "type": "object",
            "required": [
                "instance_stored_ok",
                "instance_stored_err",
                "study_stable_ok",
                "study_stable_err",
                "route_decide_ok",
                "route_decide_err",
                "http_requests",
                "http_errors",
                "events_dropped"
            ],
            "properties": {
                "instance_stored_ok": { "type": "integer", "minimum": 0 },
                "instance_stored_err": { "type": "integer", "minimum": 0 },
                "study_stable_ok": { "type": "integer", "minimum": 0 },
                "study_stable_err": { "type": "integer", "minimum": 0 },
                "route_decide_ok": { "type": "integer", "minimum": 0 },
                "route_decide_err": { "type": "integer", "minimum": 0 },
                "http_requests": { "type": "integer", "minimum": 0 },
                "http_errors": { "type": "integer", "minimum": 0 },
                "events_dropped": { "type": "integer", "minimum": 0 }
            }
        },
        "PluginSummary": {
            "type": "object",
            "required": ["name", "kind", "hooks", "fail_open", "stats"],
            "properties": {
                "name": { "type": "string" },
                "kind": { "type": "string" },
                "hooks": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": [
                            "instance.stored",
                            "study.stable",
                            "study.deleted",
                            "series.deleted",
                            "instance.deleted",
                            "study.anonymized",
                            "study.modified",
                            "routing.completed",
                            "routing.failed",
                            "archive.completed",
                            "archive.failed",
                            "instance.before_store",
                            "route.decide",
                            "http"
                        ]
                    }
                },
                "fail_open": { "type": "boolean" },
                "stats": { "$ref": "#/components/schemas/PluginStatsSnapshot" }
            }
        },
        "PluginHealth": {
            "type": "object",
            "required": ["name", "kind", "status", "restarts"],
            "properties": {
                "name": { "type": "string" },
                "kind": { "type": "string" },
                "status": { "type": "string", "enum": ["healthy", "degraded", "unhealthy"] },
                "detail": { "type": "string" },
                "restarts": { "type": "integer", "format": "uint64" }
            }
        },
        "AnonymizeOptions": {
            "type": "object",
            "properties": {
                "retainLongitudinalModifiedDates": { "type": "boolean" },
                "retainSafePrivate": { "type": "boolean" },
                "retainDeviceIdentity": { "type": "boolean" },
                "keepTags": { "type": "array", "items": { "type": "string" } },
                "replaceTags": {
                    "type": "object",
                    "additionalProperties": { "type": "string" }
                },
                "removeTags": { "type": "array", "items": { "type": "string" } },
                "uidRoot": { "type": ["string", "null"] }
            }
        },
        "ModifyRequest": {
            "type": "object",
            "properties": {
                "replace": {
                    "type": "object",
                    "additionalProperties": { "type": "string" }
                },
                "remove": { "type": "array", "items": { "type": "string" } }
            }
        },
        "StudyTransformResponse": {
            "type": "object",
            "required": [
                "sourceStudyUid", "studyInstanceUid", "seriesUids",
                "instancesCreated", "failed"
            ],
            "properties": {
                "sourceStudyUid": { "type": "string" },
                "studyInstanceUid": { "type": "string" },
                "seriesUids": { "type": "array", "items": { "type": "string" } },
                "instancesCreated": { "type": "integer", "minimum": 0 },
                "failed": { "type": "integer", "minimum": 0 }
            }
        },
        "RoutingJobRow": {
            "type": "object",
            "required": [
                "id", "rule_name", "target_type", "target_uid", "destination",
                "status", "attempts", "max_attempts", "created_at", "updated_at"
            ],
            "properties": {
                "id": { "type": "integer" },
                "rule_name": { "type": "string" },
                "target_type": { "type": "string", "enum": ["instance", "study"] },
                "target_uid": { "type": "string" },
                "destination": { "type": "string" },
                "status": { "type": "string", "enum": ["pending", "running", "completed", "failed"] },
                "attempts": { "type": "integer", "minimum": 0 },
                "max_attempts": { "type": "integer", "minimum": 1 },
                "next_retry_at": { "type": ["string", "null"] },
                "last_error": { "type": ["string", "null"] },
                "created_at": { "type": "string" },
                "updated_at": { "type": "string" }
            }
        },
        "PeerEchoResponse": {
            "type": "object",
            "required": ["aeTitle", "addr", "tls", "status", "latencyMs"],
            "properties": {
                "aeTitle": { "type": "string" },
                "addr": { "type": "string" },
                "tls": { "type": "boolean" },
                "status": { "type": "string", "enum": ["ok"] },
                "latencyMs": { "type": "integer", "minimum": 0 }
            }
        },
        "PeerStoreRequest": {
            "type": "object",
            "properties": {
                "studyUid": { "type": ["string", "null"] },
                "seriesUid": { "type": ["string", "null"] },
                "sopUid": { "type": ["string", "null"] }
            }
        },
        "PeerStoreResponse": {
            "type": "object",
            "required": ["aeTitle", "addr", "completed", "failed", "warning", "failedUids"],
            "properties": {
                "aeTitle": { "type": "string" },
                "addr": { "type": "string" },
                "completed": { "type": "integer", "minimum": 0 },
                "failed": { "type": "integer", "minimum": 0 },
                "warning": { "type": "integer", "minimum": 0 },
                "failedUids": { "type": "array", "items": { "type": "string" } }
            }
        },
        "ServerEvent": {
            "type": "object",
            "required": ["seq", "event", "timestamp", "orthanc", "data"],
            "properties": {
                "seq": { "type": "integer", "minimum": 1 },
                "event": {
                    "type": "string",
                    "enum": [
                        "instance.stored",
                        "study.stable",
                        "study.deleted",
                        "series.deleted",
                        "instance.deleted",
                        "study.anonymized",
                        "study.modified",
                        "routing.completed",
                        "routing.failed",
                        "archive.completed",
                        "archive.failed"
                    ]
                },
                "timestamp": { "type": "integer", "minimum": 0 },
                "orthanc": {
                    "type": "object",
                    "required": ["Seq", "ChangeType", "ResourceType", "ID", "Path", "Date"],
                    "properties": {
                        "Seq": { "type": "integer", "minimum": 1 },
                        "ChangeType": { "type": "string" },
                        "ResourceType": { "type": "string" },
                        "ID": { "type": "string" },
                        "Path": { "type": "string" },
                        "Date": { "type": "string" }
                    }
                },
                "data": { "type": "object" }
            }
        },
        "ErrorResponse": {
            "type": "object",
            "required": ["error", "status"],
            "properties": {
                "error": { "type": "string" },
                "status": { "type": "integer" }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use axum::http::{StatusCode, header};
    use http_body_util::BodyExt;

    use super::*;

    #[test]
    fn openapi_spec_is_valid_3_1_0_with_all_routes_and_schemas() {
        let spec = openapi_spec();
        assert_eq!(spec["openapi"], "3.1.0");
        assert!(spec["info"]["title"].is_string());

        let paths = spec["paths"].as_object().expect("paths object");
        for required in [
            "/api/series",
            "/api/series/{uid}",
            "/api/series/{uid}/frames/{index}",
            "/api/series/{uid}/stream",
            "/api/studies",
            "/api/studies/{uid}",
            "/api/studies/{study}/anonymize",
            "/api/studies/{study}/modify",
            "/api/events/studies",
            "/api/events/ws",
            "/api/events/history",
            "/api/sdks",
            "/api/sdks/{lang}/{file}",
            "/api/instances",
            "/api/instances/{sop}",
            "/api/archives",
            "/api/archives/{job}",
            "/api/metrics",
            "/api/metrics/history",
            "/api/console/series",
            "/api/plugins",
            "/api/plugins/{name}/health",
            "/api/plugins/{name}/{path}",
            "/api/routing/jobs",
            "/api/peers/{ae_title}/echo",
            "/api/peers/{ae_title}/store",
            "/healthz",
            "/readyz",
            "/metrics",
            "/openapi.json",
            "/dicom-web/studies",
            "/dicom-web/series",
            "/dicom-web/instances",
            "/dicom-web/studies/{study}/series",
            "/dicom-web/studies/{study}/instances",
            "/dicom-web/studies/{study}/series/{series}/instances",
            "/dicom-web/studies/{study}/metadata",
            "/dicom-web/studies/{study}/series/{series}/metadata",
            "/dicom-web/studies/{study}/series/{series}/instances/{instance}/metadata",
            "/dicom-web/studies/{study}",
            "/dicom-web/studies/{study}/series/{series}",
            "/dicom-web/studies/{study}/series/{series}/instances/{instance}",
            "/dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{list}",
            "/dicom-web/studies/{study}/series/{series}/instances/{instance}/bulk/{path}",
            "/dicom-web/studies/{study}/rendered",
            "/dicom-web/studies/{study}/thumbnail",
            "/dicom-web/studies/{study}/series/{series}/rendered",
            "/dicom-web/studies/{study}/series/{series}/thumbnail",
            "/dicom-web/studies/{study}/series/{series}/instances/{instance}/rendered",
            "/dicom-web/studies/{study}/series/{series}/instances/{instance}/thumbnail",
            "/dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{list}/rendered",
            "/dicom-web/studies/{study}/series/{series}/instances/{instance}/frames/{frame}/thumbnail",
        ] {
            assert!(paths.contains_key(required), "missing path {required}");
        }

        // STOW-RS and DELETE share /dicom-web/studies/{study} with GET.
        assert!(paths["/dicom-web/studies"]["get"].is_object());
        assert!(paths["/dicom-web/studies"]["post"].is_object());
        assert!(paths["/dicom-web/studies/{study}"]["get"].is_object());
        assert!(paths["/dicom-web/studies/{study}"]["post"].is_object());
        assert!(paths["/dicom-web/studies/{study}"]["delete"].is_object());
        assert!(paths["/dicom-web/studies/{study}/series/{series}"]["delete"].is_object());
        assert!(
            paths["/dicom-web/studies/{study}/series/{series}/instances/{instance}"]["delete"]
                .is_object()
        );
        assert!(paths["/api/studies/{uid}"]["delete"].is_object());
        assert!(paths["/api/series/{uid}"]["delete"].is_object());
        assert!(paths["/api/instances/{sop}"]["delete"].is_object());

        let schemas = spec["components"]["schemas"]
            .as_object()
            .expect("schemas object");
        for schema in [
            "SeriesSummary",
            "FrameInfo",
            "StudyStatusRow",
            "StudyStableEvent",
            "StoredEvent",
            "DeleteResult",
            "DeletedEvent",
            "WebhookEnvelope",
            "PluginSummary",
            "PluginHealth",
            "PluginStatsSnapshot",
            "AnonymizeOptions",
            "ModifyRequest",
            "StudyTransformResponse",
            "RoutingJobRow",
            "PeerEchoResponse",
            "PeerStoreRequest",
            "PeerStoreResponse",
            "ServerEvent",
        ] {
            assert!(schemas.contains_key(schema), "missing schema {schema}");
        }

        let bearer = &spec["components"]["securitySchemes"]["bearerAuth"];
        assert_eq!(bearer["type"], "http");
        assert_eq!(bearer["scheme"], "bearer");
        assert_eq!(bearer["bearerFormat"], "JWT");

        let stream_params = paths["/api/series/{uid}/stream"]["get"]["parameters"]
            .as_array()
            .expect("stream parameters array");
        let flow = stream_params
            .iter()
            .find(|p| p["name"] == "flow")
            .expect("flow query parameter on /api/series/{uid}/stream");
        assert_eq!(flow["in"], "query");
        assert_eq!(flow["schema"]["enum"], json!(["credit"]));
    }

    #[test]
    fn docs_openapi_json_matches_spec() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/openapi.json");
        let spec = openapi_spec();
        if std::env::var_os("UPDATE_OPENAPI").is_some() {
            let pretty = serde_json::to_string_pretty(&spec).expect("serialize openapi spec");
            std::fs::write(&path, format!("{pretty}\n"))
                .unwrap_or_else(|e| panic!("failed to write {}: {e}", path.display()));
        }
        let content = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        let on_disk: Value = serde_json::from_str(&content)
            .unwrap_or_else(|e| panic!("failed to parse {}: {e}", path.display()));
        assert_eq!(
            on_disk, spec,
            "docs/openapi.json has drifted from openapi::openapi_spec()"
        );
    }

    #[tokio::test]
    async fn get_openapi_returns_json_200() {
        let res = get_openapi().await;
        assert_eq!(res.status(), StatusCode::OK);
        let ct = res
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(ct.contains("application/json"), "content-type was {ct:?}");
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let parsed: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(parsed["openapi"], "3.1.0");
    }
}
