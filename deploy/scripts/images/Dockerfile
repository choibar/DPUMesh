# The three images of DPUMesh, from the directory build-images.sh gathers. No command runs in a
# stage of the target platform, so the DPU's image is built on an x86 machine.
#
# DOCA is in none of them: the Pods mount the node's own /opt/mellanox, the version its
# BlueField runs with.
FROM --platform=$BUILDPLATFORM python:3.12-slim-trixie AS packages
ARG TARGETARCH
RUN case $TARGETARCH in arm64) machine=aarch64 ;; *) machine=x86_64 ;; esac; \
    pip install --quiet --no-cache-dir --only-binary=:all: --platform manylinux_2_28_$machine \
        --platform manylinux2014_$machine --target /packages cryptography==44.0.3

FROM python:3.12-slim-trixie AS programs
COPY --from=packages /packages /usr/local/lib/python3.12/site-packages
COPY control /opt/dpumesh/control
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

FROM programs AS controller
USER 65532:65532

FROM golang:1.27.4-trixie AS driver
WORKDIR /source
COPY control/host/dra/go.mod control/host/dra/go.sum ./
RUN go mod download
COPY control/host/dra ./
RUN CGO_ENABLED=0 go build -trimpath -o /dpumesh-dra .

FROM programs AS host
COPY --from=driver /dpumesh-dra /usr/local/bin/
COPY host/ /

FROM programs AS dpu
COPY dpu/ /
