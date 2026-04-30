FROM golang:1.26-alpine AS builder

WORKDIR /app

COPY go-common ./go-common
COPY src ./src

WORKDIR /app/src
RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/chatrix ./cmd/server

FROM alpine:3.20

RUN adduser -D -H -u 10001 app

WORKDIR /app
COPY --from=builder /out/chatrix /usr/local/bin/chatrix
COPY src/config/local.yaml /etc/chatrix/config.yaml

USER app
EXPOSE 8000

ENTRYPOINT ["chatrix"]
CMD ["-config", "/etc/chatrix/config.yaml"]

