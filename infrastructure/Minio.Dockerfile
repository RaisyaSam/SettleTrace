FROM golang:1.25-bookworm AS build
ENV CGO_ENABLED=0 GOMAXPROCS=3 GOMEMLIMIT=2250MiB
ARG VERSION=v0.0.0-20251015172955-9e49d5e7a648
RUN go mod download github.com/minio/minio@${VERSION}
WORKDIR /go/pkg/mod/github.com/minio/minio@${VERSION}
RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod/cache \
    go build -trimpath -ldflags="-s -w" -o /minio .
FROM debian:bookworm-slim
COPY --from=build /minio /usr/local/bin/minio
ENTRYPOINT ["minio"]
