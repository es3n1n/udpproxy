FROM --platform=$BUILDPLATFORM golang:1.26-bookworm AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
	go build -trimpath -ldflags="-s -w" -o /out/udp-router ./cmd/proxy

FROM gcr.io/distroless/static:nonroot
COPY --from=build /out/udp-router /udp-router
EXPOSE 1337/udp
USER nonroot:nonroot
ENTRYPOINT ["/udp-router"]
