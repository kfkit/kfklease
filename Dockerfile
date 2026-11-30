# Cross-compiles on the build platform: a multi-arch build does not need
# emulation for the Go toolchain, only for the (empty) distroless base.
#
# PKG is the package to build; the default is the scaler, the stand also
# builds examples/heartbeat. The binary is installed on PATH under the last
# element of PKG (kfklease-scaler, heartbeat), and the image's entrypoint
# is that name: the last stage of this file is the one named after it.
ARG PKG=./cmd/kfklease-scaler

FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
ARG TARGETOS TARGETARCH PKG
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# /app is the path of the binary up to 0.5.1, kept as a link for one
# release so that a `command: ["/app"]` keeps working.
RUN name=$(basename "$PKG") && mkdir -p /out/usr/local/bin && \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags='-s -w' -o "/out/usr/local/bin/$name" "$PKG" && \
    ln -s "/usr/local/bin/$name" /out/app

FROM gcr.io/distroless/static-debian12:nonroot AS base
COPY --from=build /out/ /
USER nonroot
EXPOSE 9090 9091

# One stage per binary, named as the binary: ENTRYPOINT takes no build
# arguments, FROM does.
FROM base AS kfklease-scaler
ENTRYPOINT ["kfklease-scaler"]

FROM base AS heartbeat
ENTRYPOINT ["heartbeat"]

FROM ${PKG##*/}
