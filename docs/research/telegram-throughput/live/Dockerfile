FROM rust:1.97.1-bookworm AS build
WORKDIR /workspace
COPY Cargo.toml Cargo.lock buf.yaml pnpm-lock.yaml ./
RUN mkdir -p node_modules/.bin && curl -fsSL "https://github.com/bufbuild/buf/releases/download/v1.76.0/buf-Linux-$(uname -m)" -o node_modules/.bin/buf && chmod +x node_modules/.bin/buf
COPY contracts/ contracts/
COPY crates/ crates/
COPY services/ services/
COPY infra/nats/streams.rs infra/nats/streams.rs
ENV CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
RUN cargo build --locked -p telegram-app -p originals-app -p operations-app -p sources-app && cargo build --locked -p messaging --example nats-streams

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/* && install -d -m 0700 -o 10001 -g 10001 /var/lib/telegram-session
COPY --from=build /workspace/target/debug/*-app /usr/local/bin/
COPY --from=build /workspace/target/debug/examples/nats-streams /usr/local/bin/
USER 10001:10001
ENTRYPOINT ["telegram-app"]
