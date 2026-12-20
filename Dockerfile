FROM rust:bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d AS builder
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

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && groupadd -g 1000 app && useradd -u 1000 -g 1000 -s /sbin/nologin app
COPY --from=builder /app/target/release/anthropic-lb /usr/local/bin/
USER 1000
EXPOSE 8082
ENTRYPOINT ["anthropic-lb"]
CMD ["/etc/anthropic-lb/config.toml"]
