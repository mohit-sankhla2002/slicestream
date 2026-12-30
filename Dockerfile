# syntax=docker/dockerfile:1.7
#
# SliceStream production container image (server + bundled native plugins).
#
#   docker build -t slicestream:dev .
#   docker run --rm -p 8080:8080 -p 11112:11112 -v slicestream-data:/var/lib/slicestream slicestream:dev
#
# Stage 1 builds `slicestream-server` and the bundled native `exec` plugins
# (`slicestream-plugin-event-bridge` and `slicestream-plugin-orthanc-compat`)
# with the locked dependency set (MSRV 1.88, edition 2024).
# Stage 2 is distroless (glibc + libgcc + CA certificates, no shell, no
# package manager) and runs as the distroless `nonroot` user (UID/GID 65532).

ARG RUST_VERSION=1.88

FROM rust:${RUST_VERSION}-bookworm AS builder
WORKDIR /src

# Only what the workspace build needs (including `sdk/` embedded into
# `slicestream-server` via `include_str!` for direct `/api/sdks` downloads).
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor
COPY wit ./wit
COPY sdk ./sdk

# `target/` lives in a cache mount, so binaries have to be copied out
# within the same RUN.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --release --locked \
      -p slicestream-server \
      -p slicestream-plugin-event-bridge \
      -p slicestream-plugin-orthanc-compat \
 && install -D -m 0755 target/release/slicestream-server /out/usr/local/bin/slicestream-server \
 && install -D -m 0755 target/release/slicestream-plugin-event-bridge /out/usr/share/slicestream/plugins/event-bridge/slicestream-plugin-event-bridge \
 && install -D -m 0755 target/release/slicestream-plugin-orthanc-compat /out/usr/share/slicestream/plugins/orthanc-compat/slicestream-plugin-orthanc-compat

# Demo viewer / test console assets ([http] web_dir), bundled plugin manifests,
# and polyglot SDKs (Python, JavaScript/TypeScript, Java).
COPY web ./web
COPY plugins/bundled ./plugins/bundled
RUN mkdir -p /out/usr/share/slicestream /out/var/lib/slicestream \
 && cp -a web /out/usr/share/slicestream/web \
 && rm -rf /out/usr/share/slicestream/web/tests \
 && cp -a sdk /out/usr/share/slicestream/sdk \
 && rm -rf /out/usr/share/slicestream/sdk/python/tests \
           /out/usr/share/slicestream/sdk/typescript/tests \
           /out/usr/share/slicestream/sdk/java/src/test \
 && find /out/usr/share/slicestream/sdk -type d -name '__pycache__' -exec rm -rf {} + \
 && cp plugins/bundled/event-bridge/plugin.toml /out/usr/share/slicestream/plugins/event-bridge/plugin.toml \
 && cp plugins/bundled/orthanc-compat/plugin.toml /out/usr/share/slicestream/plugins/orthanc-compat/plugin.toml

FROM gcr.io/distroless/cc-debian12:nonroot AS runtime

LABEL org.opencontainers.image.title="slicestream" \
      org.opencontainers.image.description="DICOM server that streams slices in scroll order (DICOMweb, DIMSE, WebSocket, hybrid plugins)" \
      org.opencontainers.image.source="https://github.com/mohit-sankhla2002/slicestream" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0"

COPY --from=builder /out/usr/local/bin/slicestream-server /usr/local/bin/slicestream-server
COPY --from=builder /out/usr/share/slicestream/web /usr/share/slicestream/web
COPY --from=builder /out/usr/share/slicestream/plugins /usr/share/slicestream/plugins
COPY --from=builder /out/usr/share/slicestream/sdk /usr/share/slicestream/sdk
# Storage root, owned by the runtime user so a fresh named volume inherits
# writable ownership.
COPY --from=builder --chown=65532:65532 /out/var/lib/slicestream /var/lib/slicestream

# Container defaults: listen on all interfaces, absolute paths for storage,
# viewer assets, and bundled plugins directory. Mount your own TOML over
# /etc/slicestream/slicestream.toml to customize or enable bundled plugins.
COPY <<"EOF" /etc/slicestream/slicestream.toml
[storage]
root = "/var/lib/slicestream"

[http]
addr = "0.0.0.0:8080"
web_dir = "/usr/share/slicestream/web"

[dimse]
addr = "0.0.0.0:11112"

[plugin_manager]
enabled = true
dir = "/var/lib/slicestream/plugins"
auto_discover = true
EOF

# tracing-subscriber honours NO_COLOR: plain log lines for log collectors.
ENV NO_COLOR=1

USER 65532:65532
WORKDIR /var/lib/slicestream
# 8080: HTTP (DICOMweb, REST API, WebSocket streams, plugins, viewer). 11112: DIMSE.
EXPOSE 8080 11112
VOLUME ["/var/lib/slicestream"]

ENTRYPOINT ["/usr/local/bin/slicestream-server"]
CMD ["--config", "/etc/slicestream/slicestream.toml", "serve"]
