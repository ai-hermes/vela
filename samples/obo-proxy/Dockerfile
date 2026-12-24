# syntax=docker/dockerfile:1

FROM golang:1.23-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/obo-proxy ./cmd/obo-proxy

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/obo-proxy /usr/local/bin/obo-proxy
USER 65532:65532
EXPOSE 8443
ENTRYPOINT ["/usr/local/bin/obo-proxy"]
