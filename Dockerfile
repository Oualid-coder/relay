# One image holding both binaries; the compose service picks the command.
FROM golang:1.26.11-alpine3.24 AS build
# The image pins GOTOOLCHAIN=local; auto lets the toolchain line of go.mod decide
# (checksum-verified download), so go.mod stays the single source of truth.
ENV GOTOOLCHAIN=auto
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api ./api
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/api ./cmd/worker

# The binaries are static: the runtime image holds them, the CA certificates
# and nothing else. No shell, no package manager, no OS package to patch.
# Health checks run `<binary> healthcheck`.
FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/ /usr/local/bin/
ENV PATH=/usr/local/bin
USER 10001:10001
