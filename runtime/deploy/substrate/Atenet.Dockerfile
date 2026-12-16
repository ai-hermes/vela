FROM docker.1panel.live/library/golang:1.27-bookworm AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go test -mod=vendor ./internal/egresspolicy ./cmd/atenet/internal/router/egress
RUN CGO_ENABLED=0 go build -mod=vendor -trimpath -o /out/atenet ./cmd/atenet

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/atenet /ko-app/atenet
ENTRYPOINT ["/ko-app/atenet"]
