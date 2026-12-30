# Published to ghcr.io/bhf/aeron-cache-recorder by .github/workflows/release.yml. Supports both transports.
#
#   docker build -t aeron-cache-recorder .
#   docker run --rm -p 8080:8080 -e DATABASE_URL=postgres://... aeron-cache-recorder

FROM rust:1-bookworm AS builder
# The Aeron C client needs CMake 3.30 or later, and Debian bookworm has 3.25.
ARG CMAKE_VERSION=3.30.5
RUN apt-get update \
 && apt-get install -y --no-install-recommends clang libclang-dev libbsd-dev uuid-dev \
 && rm -rf /var/lib/apt/lists/* \
 && curl -fsSL "https://github.com/Kitware/CMake/releases/download/v${CMAKE_VERSION}/cmake-${CMAKE_VERSION}-linux-$(uname -m).tar.gz" \
    | tar -xz -C /opt \
 && ln -s /opt/cmake-*/bin/cmake /usr/local/bin/cmake \
 && rustup component add rustfmt
WORKDIR /app
COPY . .
RUN cargo build --release --locked --features aeron \
 && mkdir /out \
 && find target/release -name 'libaeron*.so*' -exec cp -a {} /out/ \;

FROM debian:bookworm-slim
# ca-certificates also brings in OpenSSL, which the Aeron Cache client links to.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates libbsd0 libuuid1 \
 && rm -rf /var/lib/apt/lists/*
COPY --from=builder /out/ /usr/local/lib/
COPY --from=builder /app/target/release/aeron-cache-recorder /usr/local/bin/aeron-cache-recorder
RUN ldconfig
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["aeron-cache-recorder"]
CMD ["serve"]
