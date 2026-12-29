FROM rust:1.97.1-bookworm AS build
WORKDIR /workspace
COPY Cargo.toml Cargo.lock buf.yaml pnpm-lock.yaml ./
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
COPY contracts/ contracts/
COPY crates/ crates/
COPY services/ services/
ENV CARGO_BUILD_JOBS=2
RUN cargo build --locked --release -p telegram-app

FROM build AS fixtures
RUN cargo build --release --locked -p telegram-adapters --example session_fixture

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/*
RUN install -d -m 0700 -o 10001 -g 10001 /var/lib/telegram-session
COPY --from=build /workspace/target/release/telegram-app /usr/local/bin/
USER 10001:10001
ENTRYPOINT ["telegram-app"]

FROM runtime AS session-test
COPY --from=fixtures /workspace/target/release/examples/session_fixture /usr/local/bin/

FROM runtime AS production
