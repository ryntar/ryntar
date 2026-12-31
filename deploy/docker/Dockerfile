# ryntar-server image: cross-compiled on the builder platform (no emulation), distroless runtime.
#   docker buildx build --platform linux/amd64,linux/arm64 -f deploy/docker/Dockerfile -t ryntar-server:dev .
FROM --platform=$BUILDPLATFORM rust:1.100.0-slim-trixie AS build
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends gcc-x86-64-linux-gnu gcc-aarch64-linux-gnu libc6-dev-amd64-cross libc6-dev-arm64-cross && rm -rf /var/lib/apt/lists/*
RUN rustup target add x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu
ENV CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc \
    CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
    CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc \
    CC_aarch64_unknown_linux_gnu=aarch64-linux-gnu-gcc \
    RYNTAR_REQUIRE_REFUSAL=1 \
    CARGO_PROFILE_RELEASE_DEBUG=false \
    CARGO_PROFILE_RELEASE_STRIP=symbols
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/src/target,id=ryntar-target-${TARGETARCH} \
    T=$([ "$TARGETARCH" = "amd64" ] && echo x86_64-unknown-linux-gnu || echo aarch64-unknown-linux-gnu) && \
    cargo build --locked --release -p rdb-server --target $T && \
    cp target/$T/release/ryntar-server /ryntar-server && mkdir -p /data

FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /ryntar-server /usr/local/bin/ryntar-server
COPY LICENSE NOTICE THIRD-PARTY.md THIRD-PARTY-CRATES.md /usr/share/licenses/ryntar/
# (no HEALTHCHECK: the image has no program that could ask; orchestrators call /_health/live)
COPY --from=build --chown=65532:65532 /data /data
VOLUME /data
USER 65532:65532
EXPOSE 9200
ENTRYPOINT ["/usr/local/bin/ryntar-server"]
CMD ["--http-addr", "0.0.0.0:9200", "--data-dir", "/data"]
