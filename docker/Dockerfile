# Build + runtime image with all elog binaries (Ubuntu's packaged gRPC).
#   docker build -f docker/Dockerfile -t elog .
FROM ubuntu:24.04
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        build-essential cmake ninja-build pkg-config \
        libgrpc++-dev libprotobuf-dev protobuf-compiler protobuf-compiler-grpc \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY CMakeLists.txt ./
COPY proto proto
COPY src src
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DELOG_BUILD_TESTS=OFF \
    && cmake --build build \
    && cp build/elog-* /usr/local/bin/ \
    && rm -rf build
WORKDIR /
