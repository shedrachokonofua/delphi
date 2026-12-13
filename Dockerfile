FROM --platform=$BUILDPLATFORM docker.io/library/golang:1.26-bookworm AS build
ARG TARGETOS=linux
ARG TARGETARCH=amd64
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/delphi ./cmd/delphi

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/delphi /usr/local/bin/delphi
EXPOSE 8080
ENV GOMEMLIMIT=190MiB
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/delphi"]
