# syntax=docker/dockerfile:1

FROM rust:1-alpine AS builder

RUN apk add --no-cache gcc musl-dev

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM alpine:3.22 AS runtime

RUN apk add --no-cache ca-certificates

WORKDIR /app
COPY --from=builder /app/target/release/twitch_consumer /usr/local/bin/twitch_consumer

USER 1000:1000
ENTRYPOINT ["twitch_consumer"]
