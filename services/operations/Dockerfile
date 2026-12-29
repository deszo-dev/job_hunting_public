FROM rust:1.97.1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock buf.yaml pnpm-lock.yaml ./
COPY contracts/ contracts/
COPY crates/ crates/
COPY services/ services/
RUN set -eu; \
    arch="$(uname -m)"; \
    case "$arch" in \
        x86_64) buf_arch="x86_64" ;; \
        aarch64|arm64) buf_arch="aarch64" ;; \
        *) echo "unsupported arch: $arch" >&2; exit 1 ;; \
    esac; \
    mkdir -p node_modules/.bin; \
    curl -fsSL "https://github.com/bufbuild/buf/releases/download/v1.76.0/buf-Linux-${buf_arch}" -o node_modules/.bin/buf; \
    chmod +x node_modules/.bin/buf
ENV CARGO_BUILD_JOBS=2
RUN cargo build --locked --release -p operations-app

FROM debian:bookworm-slim
COPY --from=build /src/target/release/operations-app /usr/local/bin/operations
USER 65532:65532
ENV OPERATIONS_LOG_FORMAT=json
ENV OPERATIONS_READINESS_ADDR=0.0.0.0:9080
EXPOSE 9080
ENTRYPOINT ["/usr/local/bin/operations"]
