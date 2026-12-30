# Published to ghcr.io/bhf/aeron-cache-recorder by .github/workflows/release.yml.
#
#   docker build -t aeron-cache-recorder .
#   docker run --rm -p 8080:8080 -e DATABASE_URL=postgres://... aeron-cache-recorder

FROM rust:1-bookworm AS builder
WORKDIR /app
COPY . .
RUN cargo build --release --locked

FROM debian:bookworm-slim
# ca-certificates also brings in OpenSSL, which the Aeron Cache client links to.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/aeron-cache-recorder /usr/local/bin/aeron-cache-recorder
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["aeron-cache-recorder"]
CMD ["serve"]
