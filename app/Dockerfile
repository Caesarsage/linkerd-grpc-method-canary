# syntax=docker/dockerfile:1

# Build on the machine's own architecture and cross-compile for the target,
# so an arm64 laptop and an amd64 CI runner both build quickly.
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/server ./cmd/client

# Distroless static: no shell, no package manager, runs as a non-root user.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/server /out/client /
# The version label and any deliberate faults are baked into the image, so a
# release is just a new image tag.
ARG APP_VERSION=dev
ARG FAIL_METHODS=""
ENV APP_VERSION=$APP_VERSION FAIL_METHODS=$FAIL_METHODS
EXPOSE 50051
ENTRYPOINT ["/server"]
