# One image holding both binaries; the compose service picks the command.
FROM golang:1.26.11-alpine3.24 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api ./api
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/api ./cmd/worker

FROM alpine:3.24.4
RUN adduser -D -u 10001 relay
USER relay
COPY --from=build /out/ /usr/local/bin/
