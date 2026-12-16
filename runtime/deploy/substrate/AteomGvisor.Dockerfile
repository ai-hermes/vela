FROM docker.1panel.live/library/golang:1.27-bookworm AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go test -mod=vendor ./internal/atunnel
RUN CGO_ENABLED=0 go test -mod=vendor -run '^$' ./cmd/ateom-gvisor ./internal/ateomnet/...
RUN CGO_ENABLED=0 go build -mod=vendor -trimpath -o /out/ateom-gvisor ./cmd/ateom-gvisor

FROM localhost:5001/warjiang/substrate/ateom-gvisor:v0.1.0@sha256:fda5232d516eb90db5b6640e4146c3498f3af8816ca7f46f9b34613f9d09af41
COPY --from=build /out/ateom-gvisor /ko-app/ateom-gvisor
