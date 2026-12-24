# Build stage
FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/memory-mcp ./cmd/memory-mcp

# Runtime stage
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/memory-mcp /memory-mcp
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/memory-mcp"]
