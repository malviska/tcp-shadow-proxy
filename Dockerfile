# Build with the oldest supported Go, so the image also proves go.mod's minimum.
FROM golang:1.20-alpine AS build
ARG VERSION=dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" \
      -o /out/shadowproxy ./cmd/shadowproxy

FROM gcr.io/distroless/static-debian11:nonroot
COPY --from=build /out/shadowproxy /shadowproxy
USER nonroot:nonroot
ENTRYPOINT ["/shadowproxy"]
CMD ["-config", "/etc/shadowproxy/config.json", "-log-json"]
