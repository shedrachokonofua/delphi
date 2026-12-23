# `docker build .` compiles Delphi in the `build` stage. CI passes BINARY=prebuilt instead and supplies
# dist/delphi-<arch>, compiled by its compile:delphi job with the same script.
ARG BINARY=build

FROM --platform=$BUILDPLATFORM docker.io/library/golang:1.27-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# Declared here, not above, so both platforms share one module download.
ARG TARGETARCH
RUN bash scripts/build-release.sh "$TARGETARCH" /out/delphi

FROM scratch AS prebuilt
ARG TARGETARCH
COPY --chmod=0755 dist/delphi-${TARGETARCH} /out/delphi

FROM ${BINARY} AS binary

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=binary /out/delphi /usr/local/bin/delphi
EXPOSE 8080
ENV GOMEMLIMIT=190MiB
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/delphi"]
