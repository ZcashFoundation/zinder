# syntax=docker/dockerfile:1.29.0

FROM rust:1.97.1-bookworm@sha256:0e2bcaef56d041a486784e54104a81aebe0da44bd03019bd70bc0401e42e4a97 AS build
WORKDIR /src
ARG REVISION=de86a1c50b9d9dce6f2283f82ab2a18252182ce2
ADD https://github.com/valargroup/wallet-pir.git#${REVISION} ./
ENV CFLAGS=-mpclmul CXXFLAGS=-mpclmul CARGO_BUILD_JOBS=12 CARGO_INCREMENTAL=0 \
    RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"
RUN --mount=type=cache,id=zinder-pir-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=zinder-pir-git,target=/usr/local/cargo/git \
    cargo build --locked --release -p pir-query-server \
        --features enhance,status,transparent-history,transparent-detail,receiver,native-reinspiring \
    && cargo build --locked --profile release-fast \
        -p enhance-pir-client --bin enhance-pir-cli --features enhance-pir-client/native-reinspiring \
        -p pir-publisher --bin pir-publisher --features pir-publisher/status,pir-publisher/native-reinspiring \
        -p transparent-tools --bin quality-canary --bin txid-quality-canary \
        -p receiver-indexer --bin receiver-probe \
    && mkdir -p /out/probe/fixtures \
    && cp LICENSE target/release/pir-query-server /out/ \
    && printf '%s\n' "$REVISION" > /out/revision \
    && cp tools/deploy/pir-probe /out/probe/ \
    && cp tools/deploy/probe/*.json /out/probe/fixtures/ \
    && cd target/release-fast \
    && cp enhance-pir-cli pir-publisher quality-canary txid-quality-canary receiver-probe /out/probe/

FROM python:3.13-slim-bookworm@sha256:1284ed9f6807edb3fb05db99bce501971395b964ea445bc6d19d4eb5712ffeb6
WORKDIR /opt/pir
ENV RUST_LOG=info
RUN install -d -m 0700 -o 10001 -g 10001 /srv/wallet-pir-query
COPY --from=build /out/ ./
COPY --chmod=0444 query-server.json ./
COPY --chmod=0555 replica.py /usr/local/bin/pir-replica
USER 10001:10001
ENTRYPOINT ["pir-replica"]
CMD ["start"]
