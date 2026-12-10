FROM ubuntu:24.04

RUN apt-get update && apt-get install -y \
    g++ \
    cmake \
    make \
    nlohmann-json3-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY CMakeLists.txt .
COPY broker ./broker

RUN cmake -S . -B build && cmake --build build

EXPOSE 8080

CMD ["./build/taskflow_broker"]