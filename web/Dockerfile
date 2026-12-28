# Build from the repo root:  docker build -f web/Dockerfile -t kv-console .
# Run:                       docker run --rm --init -p 127.0.0.1:8080:8080 kv-console
# The first two layers match bench/Dockerfile so they are reused from cache.
FROM ubuntu:22.04
RUN apt-get update && apt-get install -y --no-install-recommends \
    g++ cmake make git ca-certificates protobuf-compiler libprotobuf-dev \
    libboost-dev libboost-serialization-dev
RUN git clone --depth 1 https://github.com/chenshuo/muduo.git /opt/muduo \
    && cmake -S /opt/muduo -B /opt/muduo/build -DCMAKE_BUILD_TYPE=Release -DMUDUO_BUILD_EXAMPLES=OFF \
    && cmake --build /opt/muduo/build --target install -j"$(nproc)"
RUN apt-get update && apt-get install -y --no-install-recommends python3
COPY . /src
RUN bash /src/web/build.sh
EXPOSE 8080
CMD ["python3", "/src/web/gateway.py"]
