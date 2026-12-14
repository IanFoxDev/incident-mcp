# syntax=docker/dockerfile:1

# Cross-compiles on the build machine for each target platform, no emulation needed.
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
ARG TARGETOS TARGETARCH
ARG VERSION=dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY internal internal
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/incident-mcp ./cmd/incident-mcp

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/incident-mcp /incident-mcp
EXPOSE 8080
# Numeric, so Kubernetes can check runAsNonRoot without knowing the name.
USER 65532:65532
ENTRYPOINT ["/incident-mcp"]
CMD ["serve", "-http"]
