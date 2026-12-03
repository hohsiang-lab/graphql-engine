# Build the patched v3 source in this checkout. Original pins are in engine-source.json.
FROM docker.io/library/rust:1.94.1-bookworm@sha256:6ae102bdbf528294bc79ad6e1fae682f6f7c2a6e6621506ba959f9685b308a55 AS engine-builder
ENV DEBIAN_FRONTEND=noninteractive \
    RUSTUP_TOOLCHAIN=1.94.1 \
    CARGO_BUILD_JOBS=2 \
    RUSTFLAGS="-C link-arg=-fuse-ld=lld" \
    SOURCE_DATE_EPOCH=0
COPY packaging/hohsiang-engine/engine-source.json /engine-source.json
# Freeze the signed Debian package indexes as well as the OCI base image.
RUN printf '%s\n' \
      'Types: deb' \
      'URIs: https://snapshot.debian.org/archive/debian/20261119T000000Z/' \
      'Suites: bookworm bookworm-updates' \
      'Components: main' \
      'Signed-By: /usr/share/keyrings/debian-archive-keyring.gpg' \
      'Check-Valid-Until: no' \
      '' \
      'Types: deb' \
      'URIs: https://snapshot.debian.org/archive/debian-security/20261119T000000Z/' \
      'Suites: bookworm-security' \
      'Components: main' \
      'Signed-By: /usr/share/keyrings/debian-archive-keyring.gpg' \
      'Check-Valid-Until: no' \
      > /etc/apt/sources.list.d/debian.sources \
    && apt-get update \
    && apt-get install --no-install-recommends --yes \
       ca-certificates curl git jq libssl-dev lld pkg-config protobuf-compiler
COPY packaging/hohsiang-engine/patches/conditional-directives.patch /conditional-directives.patch
# The patch is retained as migration evidence; its changes already live in v3/.
RUN printf '%s\n' \
      '6d5b4cee0d0cfb722b4760dea7f4978f1130bc39c3bd10b3d22a1ecb3e9d2a3e  /conditional-directives.patch' \
      | sha256sum --check --strict \
    && jq --exit-status \
       '.upstream.revision == "e2fe50dc76b934d5c3bb3e14c8b763160be30c7f" and .patch.sha256 == "6d5b4cee0d0cfb722b4760dea7f4978f1130bc39c3bd10b3d22a1ecb3e9d2a3e" and .rustVersion == "1.94.1" and .releaseVersion == "ngo1171-e2fe50dc-6d5b4cee"' \
       /engine-source.json
COPY v3 /src/hasura/v3
WORKDIR /src/hasura/v3
RUN printf '%s\n' \
      'a7ee9d282263276fb0d3dea9273b7193270c0a0068a58d012457fde936409fc0  Cargo.lock' \
      | sha256sum --check --strict \
    && cargo test --locked -p lang-graphql \
    && RELEASE_VERSION=ngo1171-e2fe50dc-6d5b4cee cargo build --locked --release --bin engine \
    && install -D -m 0555 target/release/engine /out/engine \
    && sha256sum /out/engine > /out/engine.sha256

FROM docker.io/library/debian:bookworm-20261104-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc AS engine-runtime
ENV DEBIAN_FRONTEND=noninteractive
COPY --from=engine-builder /etc/apt/sources.list.d/debian.sources /etc/apt/sources.list.d/debian.sources
COPY --from=engine-builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
RUN apt-get update \
    && apt-get install --no-install-recommends --yes ca-certificates libssl3 libgcc-s1
COPY --from=engine-builder /out/engine /usr/local/bin/engine
COPY --from=engine-builder /out/engine.sha256 /usr/local/share/ngo1171-engine/engine.sha256
COPY packaging/hohsiang-engine/engine-source.json /usr/local/share/ngo1171-engine/engine-source.json
ARG SOURCE_REVISION=unknown
ARG SOURCE_DIRTY=true
LABEL org.opencontainers.image.source="https://github.com/hohsiang-lab/graphql-engine" \
      org.opencontainers.image.revision="$SOURCE_REVISION" \
      io.hohsiang.engine.source-dirty="$SOURCE_DIRTY" \
      io.hohsiang.engine.upstream-revision="e2fe50dc76b934d5c3bb3e14c8b763160be30c7f" \
      io.hohsiang.engine.patch-sha256="6d5b4cee0d0cfb722b4760dea7f4978f1130bc39c3bd10b3d22a1ecb3e9d2a3e"
COPY packaging/hohsiang-engine/LICENSE packaging/hohsiang-engine/compliance/rust-dependencies.tsv packaging/hohsiang-engine/compliance/rust-license-texts.txt packaging/hohsiang-engine/compliance/debian-packages.tsv packaging/hohsiang-engine/compliance/debian-copyright.txt /usr/local/share/engine-licenses/
USER 1000
ENTRYPOINT ["/usr/local/bin/engine"]
