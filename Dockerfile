FROM node:24-bookworm-slim AS ui
WORKDIR /src/ui
COPY ui/package.json ui/package-lock.json ./
RUN npm ci
COPY ui/ ./
RUN npm run build

FROM rust:1-bookworm AS server
WORKDIR /src
COPY server/ server/
COPY --from=ui /src/ui/dist ui/dist
RUN cargo build --release --locked --manifest-path server/Cargo.toml

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home mat
COPY --from=server /src/server/target/release/kafka-mat /usr/local/bin/kafka-mat
COPY LICENSE /usr/share/doc/kafka-mat/LICENSE
USER 10001
ENV KMAT_LISTEN=0.0.0.0:8787 KMAT_CONFIG=/etc/kafka-mat/configuration.json
EXPOSE 8787
ENTRYPOINT ["kafka-mat"]
