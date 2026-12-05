FROM rust:bookworm@sha256:e8e9a26557403bec5a37ba8b0c3f57ec0992f984ade7dee820071ab418a86b85 AS builder
WORKDIR /app
# rust-toolchain.toml must ride along: rustup in the builder reads it, keeping
# the image on the pinned compiler. Drop it and the build silently floats on
# whatever stable the base image ships — untested by CI.
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY src/ src/
# GIT_SHA feeds anthropic_lb_info{revision} on /metrics; defaults to "unknown"
# so a plain `docker build .` still works.
ARG GIT_SHA=unknown
RUN ANTHROPIC_LB_GIT_SHA=$GIT_SHA cargo build --release --locked

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && groupadd -g 1000 app && useradd -u 1000 -g 1000 -s /sbin/nologin app
COPY --from=builder /app/target/release/anthropic-lb /usr/local/bin/
USER 1000
EXPOSE 8082
ENTRYPOINT ["anthropic-lb"]
CMD ["/etc/anthropic-lb/config.toml"]
