# ---- Stage 1: build the Go program ----
FROM golang:1.27-alpine AS build
WORKDIR /src

# Download dependencies first (cached unless go.mod/go.sum change)
COPY go.mod go.sum ./
RUN go mod download

# Copy the code and build a small static binary
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /stocksync ./cmd/api

# ---- Stage 2: tiny image that only contains the binary ----
FROM gcr.io/distroless/static-debian12
COPY --from=build /stocksync /stocksync
ENV GIN_MODE=release
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/stocksync"]