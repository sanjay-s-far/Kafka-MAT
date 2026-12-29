# Builds the web UI, compiles the server with the UI inside it, and ships only the result.
FROM node:24-bookworm-slim AS ui
WORKDIR /src/ui
COPY ui/package.json ui/package-lock.json ./
RUN npm ci
COPY ui/ ./
RUN npm run build

FROM rust:1-bookworm AS server
WORKDIR /src
COPY server/ server/
# store.rs compiles the database schema into the binary.
COPY deploy/postgres/schema.sql deploy/postgres/schema.sql
COPY --from=ui /src/ui/dist ui/dist
RUN cargo build --release --locked --manifest-path server/Cargo.toml

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home mat
COPY --from=server /src/server/target/release/kafka-mat /usr/local/bin/kafka-mat
COPY LICENSE /usr/share/doc/kafka-mat/LICENSE
USER 10001
# Settings come only from this file, which is mounted when the container starts.
ENV KMAT_CONFIG=/etc/kafka-mat/config.yaml
EXPOSE 8787
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s CMD ["kafka-mat", "--health"]
ENTRYPOINT ["kafka-mat"]
