FROM golang:1.25-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux \
    go build -trimpath -ldflags="-s -w" \
    -o /kvdb ./cmd/server

FROM alpine:3.22

RUN addgroup -S kvdb && adduser -S kvdb -G kvdb

COPY --from=builder /kvdb /usr/local/bin/kvdb

USER kvdb

EXPOSE 6379

ENTRYPOINT ["/usr/local/bin/kvdb"]
