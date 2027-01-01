# Small image for backups:
#   docker build --build-arg VERSION=v1.0.0 -t pgbackupgo .
# Restoring incremental backups, `restore --start` and test restores also need
# the Postgres programs, of the same major version as your server:
#   docker build --build-arg BASE=postgres:17 --build-arg RUN_AS=postgres -t pgbackupgo:pg17 .
ARG BASE=alpine:3.22

FROM --platform=$BUILDPLATFORM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=$VERSION" -o /pgbackupgo ./cmd/pgbackupgo

FROM ${BASE}
ARG RUN_AS=65532:65532
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /pgbackupgo /usr/local/bin/pgbackupgo
USER ${RUN_AS}
ENTRYPOINT ["pgbackupgo"]
CMD ["--config", "/etc/pgbackupgo.toml", "run"]
