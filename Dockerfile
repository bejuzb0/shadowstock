FROM golang:1.24-alpine AS builder

WORKDIR /app

# Download Go modules
COPY go.mod go.sum ./
RUN go mod download

# Copy the source code
COPY . .

# Build the server executable
RUN CGO_ENABLED=0 GOOS=linux go build -o shadowserver ./server

# Final lightweight stage
FROM alpine:latest  
RUN apk --no-cache add ca-certificates

WORKDIR /root/

# Copy the Pre-built binary file from the previous stage
COPY --from=builder /app/shadowserver .

# gRPC port
EXPOSE 50051
# Prometheus metrics port
EXPOSE 9090

ENTRYPOINT ["./shadowserver"]
