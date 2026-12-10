# Multi-stage build: compile with the full Go toolchain (~800 MB image), ship
# only the static binaries on a tiny distroless base (~20 MB). Smaller images
# deploy faster and have far less to attack (no shell, no package manager).

FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download            # cached layer: only reruns when deps change
COPY . .
# CGO_ENABLED=0 -> fully static binaries that run without libc.
RUN CGO_ENABLED=0 go build -o /out/api ./cmd/api && \
    CGO_ENABLED=0 go build -o /out/worker ./cmd/worker && \
    CGO_ENABLED=0 go build -o /out/receiver ./cmd/receiver && \
    CGO_ENABLED=0 go build -o /out/keygen ./cmd/keygen && \
    CGO_ENABLED=0 go build -o /out/loadtest ./cmd/loadtest

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /app/
USER nonroot
ENTRYPOINT ["/app/api"]
