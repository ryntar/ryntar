# ryntar-server image: cross-compiled on the builder platform (no emulation), distroless runtime.
#   docker buildx build --platform linux/amd64,linux/arm64 -f deploy/docker/Dockerfile -t ryntar-server:dev .
# (the images are named with their digests: see Dockerfile.alpine)
FROM --platform=$BUILDPLATFORM rust:1.100.0-slim-trixie@sha256:24516ae4487ab804e3db145c93f7240e58e225587ab9b7c62ea31a218727bf67 AS build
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
    case "$TARGETARCH" in \
      amd64) T=x86_64-unknown-linux-gnu ;; \
      arm64) T=aarch64-unknown-linux-gnu ;; \
      *) echo "no build for the architecture '$TARGETARCH': amd64 and arm64 only" >&2; exit 1 ;; \
    esac && \
    cargo build --locked --release -p rdb-server --target $T && \
    cp target/$T/release/ryntar-server /ryntar-server && mkdir -p /data

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd
COPY --from=build /ryntar-server /usr/local/bin/ryntar-server
COPY LICENSE NOTICE THIRD-PARTY.md THIRD-PARTY-CRATES.md /usr/share/licenses/ryntar/
# (no HEALTHCHECK: the image has no program that could ask; orchestrators call /_health/live)
COPY --from=build --chown=65532:65532 /data /data
VOLUME /data
USER 65532:65532
EXPOSE 9200
# (variables, not arguments: what is given to `docker run` is added to them)
ENV RYNTAR_HTTP_ADDR=0.0.0.0:9200
# (/data is `./data`, the default: a variable would win over the directory that a configuration file names)
WORKDIR /
ENTRYPOINT ["/usr/local/bin/ryntar-server"]
