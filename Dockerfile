FROM quay.io/archlinux/archlinux:latest

RUN pacman -Syu --noconfirm --needed \
      gcc cmake ninja make \
      protobuf grpc rocksdb argparse go \
    && pacman -Scc --noconfirm

WORKDIR /workspace/tinyRaftKV
COPY . .

ARG BUILD_JOBS=2
RUN cmake --preset dev \
    && cmake --build --preset dev --parallel "$BUILD_JOBS"
