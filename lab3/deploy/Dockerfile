FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS builder
ARG TARGETOS=linux
ARG TARGETARCH

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY lab3 ./lab3
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/chord ./lab3/cmd/chord && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/chord-kademlia ./lab3/cmd/chord-kademlia

FROM alpine:3.21
WORKDIR /app
COPY --from=builder /out/chord /usr/local/bin/chord
COPY --from=builder /out/chord-kademlia /usr/local/bin/chord-kademlia
ENTRYPOINT ["/usr/local/bin/chord"]
