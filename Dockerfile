# Images of the master and of a simulated worker.
#
#   docker build --target controller   -t runtime-aware-scheduler/controller .
#   docker build --target worker-agent -t runtime-aware-scheduler/worker-agent .
#
# Real workers are not containerized: they read CPU and memory from the operating
# system (Windows or Linux), and a container would hide the hardware they are meant
# to represent.

# Nothing is installed from package servers: the full Rust image has the C++ tools
# that ONNX Runtime needs, and the Debian image has the C++ library.
FROM rust:1.97-trixie AS sources
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY proto proto
COPY migrations migrations
COPY scheduler-core scheduler-core
COPY controller controller
COPY worker-agent worker-agent

# Built apart, because only the controller downloads ONNX Runtime (from cdn.pyke.io).
# The caches make repeated builds fast; they do not end up in an image.
FROM sources AS build-worker-agent
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --release --locked -p worker-agent \
    && mkdir /out \
    && cp target/release/worker-agent /out/

FROM sources AS build-controller
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --release --locked -p controller \
    && mkdir /out \
    && cp target/release/controller /out/

FROM debian:trixie-slim AS runtime
RUN useradd --system --no-create-home ras
USER ras
WORKDIR /app

FROM runtime AS controller
COPY --from=build-controller /out/controller /usr/local/bin/controller
# Used only with SCHEDULER_PREDICTOR=onnx.
COPY models/artifacts/scheduler_mlp.onnx models/artifacts/scheduler_mlp.onnx
EXPOSE 50060 9090
HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=6 \
    CMD ["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/9090"]
CMD ["controller"]

FROM runtime AS worker-agent
COPY --from=build-worker-agent /out/worker-agent /usr/local/bin/worker-agent
ENV WORKER_KIND=simulated WORKER_PORT=50051 WORKER_METRICS_PORT=51051
EXPOSE 50051 51051
HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=6 \
    CMD ["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/51051"]
CMD ["worker-agent"]
