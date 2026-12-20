FROM debian:bookworm-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make
WORKDIR /src
COPY CMakeLists.txt .
COPY include include
COPY src src
RUN cmake -B build -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF && cmake --build build -j2

FROM debian:bookworm-slim
COPY --from=build /src/build/raftkv_* /usr/local/bin/
RUN mkdir /data && chown 10001:10001 /data
USER 10001:10001
WORKDIR /data
ENTRYPOINT ["raftkv_server"]
