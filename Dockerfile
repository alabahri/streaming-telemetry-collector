FROM golang:1.23-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/collector ./cmd/collector

FROM alpine:3.20
RUN adduser -D -u 10001 collector
USER collector
COPY --from=builder /out/collector /usr/local/bin/collector
EXPOSE 4318
HEALTHCHECK --interval=15s --timeout=3s CMD wget -qO- http://127.0.0.1:4318/healthz || exit 1
ENTRYPOINT ["/usr/local/bin/collector"]
