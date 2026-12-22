# Build from the repo root:  docker build -f bench/Dockerfile -t kv-bench .
# Run:                       docker run --rm kv-bench
FROM ubuntu:22.04
RUN apt-get update && apt-get install -y --no-install-recommends \
    g++ cmake make git ca-certificates protobuf-compiler libprotobuf-dev \
    libboost-dev libboost-serialization-dev
RUN git clone --depth 1 https://github.com/chenshuo/muduo.git /opt/muduo \
    && cmake -S /opt/muduo -B /opt/muduo/build -DCMAKE_BUILD_TYPE=Release -DMUDUO_BUILD_EXAMPLES=OFF \
    && cmake --build /opt/muduo/build --target install -j"$(nproc)"
COPY . /src
RUN bash /src/bench/build.sh
CMD ["bash", "/src/bench/run.sh"]
