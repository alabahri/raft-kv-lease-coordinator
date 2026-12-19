FROM golang:1.23-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/coordinator ./cmd/coordinator

FROM alpine:3.20
RUN adduser -D -u 10001 coordinator
USER coordinator
COPY --from=builder /out/coordinator /usr/local/bin/coordinator
EXPOSE 8081
HEALTHCHECK --interval=15s --timeout=3s CMD wget -qO- http://127.0.0.1:8081/healthz || exit 1
ENTRYPOINT ["/usr/local/bin/coordinator"]
