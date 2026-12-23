# syntax=docker/dockerfile:1

# Sample commands to build and run locally:
#
# docker build -t spanner-cassandra-adapter:latest .
#
# Trusted multi-arch build using a private Go module proxy (Airlock or AOSS):
#
# docker buildx build --platform linux/amd64,linux/arm64 \
#   --build-arg GOPROXY=https://us-go.pkg.dev/artifact-foundry-prod/golang-3p-trusted \
#   --secret id=airlock_token,src=/path/to/oauth_token \
#   -t spanner-cassandra-adapter:latest .
#
# docker run -p 9042:9042 \
# -e GOOGLE_APPLICATION_CREDENTIALS="/tmp/keyfile/key.json" \
# -v /your/path/key.json:/tmp/keyfile/key.json \
# spanner-cassandra-adapter \
# --database-uri projects/your-project/instances/your-instance/databases/your-database

# Google-maintained Go 1.26.12 builder pinned by multi-arch digest.
# Cross-compile natively on $BUILDPLATFORM to avoid QEMU emulation for arm64.
FROM --platform=$BUILDPLATFORM us-docker.pkg.dev/google.com/api-project-999119582588/go-boringcrypto-internal/golang:1.26.12@sha256:316678d61ca06c78b74570b3c01bad49777d8e6bd935a5d47d3c5bd934343d49 AS builder

ARG TARGETOS
ARG TARGETARCH
ARG GOPROXY
ARG GOSUMDB
ARG GONOSUMDB

# Set the working directory inside the container to the project root
WORKDIR /app

# Download Go modules. In trusted builds, mount a short-lived OAuth2 token via
# BuildKit secret "airlock_token" so credentials are never written to a layer.
COPY go.mod go.sum ./
RUN --mount=type=secret,id=airlock_token \
    set -eu; \
    if [ -f /run/secrets/airlock_token ]; then \
        trap 'rm -f "${HOME}/.netrc"' EXIT; \
        (umask 077 && printf 'machine us-go.pkg.dev login oauth2accesstoken password %s\n' "$(cat /run/secrets/airlock_token)" > "${HOME}/.netrc"); \
    fi; \
    go mod download

# Copy the entire project source code into the container
COPY . .

# Build a statically linked binary for the target platform
RUN CGO_ENABLED=0 GOOS="${TARGETOS:-linux}" GOARCH="${TARGETARCH:-$(go env GOARCH)}" go build -o cassandra_launcher

# Use a smaller clean runtime image pinned by multi-arch digest (static-debian12:latest)
FROM gcr.io/distroless/static-debian12@sha256:d75cdd72874d4790092fcb1b058493ecf6bb5bf2b2b897045b00ff01d91843f2 AS runtime

# Copy the binary from the builder stage
COPY --from=builder /app/cassandra_launcher /cassandra_launcher

# Expose the application default port(can be override at runtime)
EXPOSE 9042

ENTRYPOINT ["/cassandra_launcher"]

# Set the CMD to enable passing golang flags (ie: --database-uri)
CMD []
