FROM --platform=$BUILDPLATFORM rust:1.94.0-bookworm@sha256:365468470075493dc4583f47387001854321c5a8583ea9604b297e67f01c5a4f AS build
ARG TARGETARCH
ARG BUILDARCH
RUN set -eu; \
    case "$TARGETARCH" in amd64) triplet=x86_64-linux-gnu ;; arm64) triplet=aarch64-linux-gnu ;; *) exit 1 ;; esac; \
    if [ "$TARGETARCH" != "$BUILDARCH" ]; then \
      dpkg --add-architecture "$TARGETARCH"; \
      rustup target add "${triplet%%-*}-unknown-linux-gnu"; \
      extra="gcc-$triplet libc6-dev-$TARGETARCH-cross libssl-dev:$TARGETARCH"; \
    fi; \
    apt-get update && apt-get install -y --no-install-recommends protobuf-compiler sqlite3 libsodium-dev "libsodium-dev:$TARGETARCH" ${extra:-}; \
    cp -L "/usr/lib/$triplet/libsodium.so.23" /tmp/libsodium.so.23; \
    echo "$triplet" > /tmp/triplet; rm -rf /var/lib/apt/lists/*
WORKDIR /build
ENV SODIUM_USE_PKG_CONFIG=1 CARGO_NET_GIT_FETCH_WITH_CLI=true
COPY Cargo.toml Cargo.lock build.rs ./
COPY libs/hbb_common libs/hbb_common
COPY src src
ENV DATABASE_URL=sqlite:///build/schema.sqlite3
RUN sed -n "/create table if not exists peer (/,/index_peer_status/p" src/database.rs | sqlite3 schema.sqlite3
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build/target,sharing=locked \
    set -eu; triplet=$(cat /tmp/triplet); output=target/release; \
    if [ "$TARGETARCH" != "$BUILDARCH" ]; then \
      target="${triplet%%-*}-unknown-linux-gnu"; \
      export CARGO_BUILD_TARGET="$target" TARGET_CC="$triplet-gcc" TARGET_AR="$triplet-ar"; \
      export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc; \
      export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc; \
      export TARGET_PKG_CONFIG_ALLOW_CROSS=1 TARGET_PKG_CONFIG_LIBDIR="/usr/lib/$triplet/pkgconfig"; \
      output="target/$target/release"; \
    fi; \
    cargo build --locked --release --bin hbbs --bin hbbr; \
    cp "$output/hbbs" "$output/hbbr" /tmp/
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /tmp/libsodium.so.23 /usr/lib/
COPY --from=build /tmp/hbbs /tmp/hbbr /usr/local/bin/
WORKDIR /data
CMD ["hbbs"]
