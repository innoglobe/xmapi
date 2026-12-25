FROM golang:1.27 AS build
WORKDIR /src
COPY . .
ARG VERSION=dev
# The two caches stay on the machine that builds, so the next build is fast.
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$VERSION" -o /xmapi ./cmd/xmapi

# This image has no shell and no other programs, and does not run as root.
FROM gcr.io/distroless/static:nonroot
WORKDIR /app
COPY --from=build /xmapi /usr/local/bin/xmapi
COPY config.yaml .
EXPOSE 8080 9090
HEALTHCHECK --interval=10s --timeout=3s --start-period=30s --start-interval=1s CMD ["xmapi", "healthcheck"]
ENTRYPOINT ["xmapi"]
CMD ["serve"]
