# syntax=docker/dockerfile:1.7
#
# SliceStream container image.
#
#   docker build -t slicestream:dev .
#   docker run --rm -p 8080:8080 -p 11112:11112 -v slicestream-data:/var/lib/slicestream slicestream:dev
#
# Stage 1 builds `slicestream-server` with the locked dependency set (MSRV
# 1.88, edition 2024). BuildKit cache mounts keep the cargo registry, git
# checkouts and `target/` between builds, so only changed crates recompile.
# Stage 2 is distroless (glibc + libgcc + CA certificates, no shell, no
# package manager) and runs as the distroless `nonroot` user (UID/GID 65532).

ARG RUST_VERSION=1.88

FROM rust:${RUST_VERSION}-bookworm AS builder
WORKDIR /src

# Only what the workspace build needs, so edits to docs/, web/, clients/
# and friends do not invalidate this layer.
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor
COPY wit ./wit

# `target/` lives in a cache mount, so the binary has to be copied out
# within the same RUN.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --release --locked -p slicestream-server \
 && install -D -m 0755 target/release/slicestream-server /out/usr/local/bin/slicestream-server

# Demo viewer / test console assets ([http] web_dir), minus the JS tests.
COPY web ./web
RUN mkdir -p /out/usr/share/slicestream /out/var/lib/slicestream \
 && cp -a web /out/usr/share/slicestream/web \
 && rm -rf /out/usr/share/slicestream/web/tests

FROM gcr.io/distroless/cc-debian12:nonroot AS runtime

LABEL org.opencontainers.image.title="slicestream" \
      org.opencontainers.image.description="DICOM server that streams slices in scroll order (DICOMweb, DIMSE, WebSocket)" \
      org.opencontainers.image.source="https://github.com/mohit-sankhla2002/slicestream" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0"

COPY --from=builder /out/usr/local/bin/slicestream-server /usr/local/bin/slicestream-server
COPY --from=builder /out/usr/share/slicestream/web /usr/share/slicestream/web
# Storage root, owned by the runtime user so a fresh named volume inherits
# writable ownership.
COPY --from=builder --chown=65532:65532 /out/var/lib/slicestream /var/lib/slicestream

# Container defaults: listen on all interfaces, absolute paths for the
# storage root and the viewer assets. Every other key keeps its built-in
# default (see slicestream.example.toml). Mount your own file over this path
# (the Helm chart does) to change anything.
COPY <<"EOF" /etc/slicestream/slicestream.toml
[storage]
root = "/var/lib/slicestream"

[http]
addr = "0.0.0.0:8080"
web_dir = "/usr/share/slicestream/web"

[dimse]
addr = "0.0.0.0:11112"
EOF

# tracing-subscriber honours NO_COLOR: plain log lines for log collectors.
ENV NO_COLOR=1

USER 65532:65532
WORKDIR /var/lib/slicestream
# 8080: HTTP (DICOMweb, REST API, WebSocket streams, viewer). 11112: DIMSE.
EXPOSE 8080 11112
VOLUME ["/var/lib/slicestream"]

# No HEALTHCHECK: distroless has no shell or curl. Orchestrators should probe
# TCP 8080 (liveness) and GET /openapi.json with `Host: localhost` (readiness)
# until dedicated /healthz and /readyz routes exist.
ENTRYPOINT ["/usr/local/bin/slicestream-server"]
CMD ["--config", "/etc/slicestream/slicestream.toml", "serve"]
