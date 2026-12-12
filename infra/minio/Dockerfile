# MinIO publishes no public container images any more, so the server and the
# `mc` client are built from source (both are open-source Go projects).
FROM golang:1.26-alpine AS build
ARG MINIO_VERSION=latest
ARG MC_VERSION=latest
ENV CGO_ENABLED=0 GOBIN=/out
RUN apk add --no-cache git && \
    go install github.com/minio/minio@${MINIO_VERSION} && \
    go install github.com/minio/mc@${MC_VERSION}

FROM alpine:3.20
RUN apk add --no-cache ca-certificates curl
COPY --from=build /out/minio /out/mc /usr/local/bin/
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
