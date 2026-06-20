FROM golang:1.25-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .

RUN go build -o server ./cmd

FROM alpine:3.20
WORKDIR /app
COPY --from=builder /app/server .

# Producer metrics endpoint. Consumer uses 2113; 
# both listed here since the same image serves both roles 
# depending on the command override.
EXPOSE 2112
EXPOSE 2113

# Default fallback. docker-compose overrides this 
# with the intended subcommand.
CMD ["./server", "producer"]
