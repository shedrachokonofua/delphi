# CloudNativePG Postgres 18 with pg_textsearch (BM25) and pgvector.
# Pinned by version and SHA-256 checksum per architecture.
FROM ghcr.io/cloudnative-pg/postgresql:18.7-standard-trixie@sha256:098d55e73d851849dc7eb0cc4d7f2c93c33c57696bcccccedbde746641e21b54

ARG TARGETARCH
ARG PG_TEXTSEARCH_VERSION=1.6.1
ARG PG_TEXTSEARCH_SHA256_amd64=752454dbdd822042320ed8476d40b1607ef5ec8b3c38dcb869828eee603a4994
ARG PG_TEXTSEARCH_SHA256_arm64=23748b2e143ae73d209ee8a6d199e333d73173efd56b4cbd90b3ccba514c5b58

USER root
RUN set -eux; \
	case "$TARGETARCH" in \
		amd64) sum="$PG_TEXTSEARCH_SHA256_amd64" ;; \
		arm64) sum="$PG_TEXTSEARCH_SHA256_arm64" ;; \
		*) echo "unsupported arch $TARGETARCH" >&2; exit 1 ;; \
	esac; \
	apt-get update; \
	apt-get install -y --no-install-recommends ca-certificates curl unzip; \
	cd /tmp; \
	curl -fsSL -o pgts.zip "https://github.com/timescale/pg_textsearch/releases/download/v${PG_TEXTSEARCH_VERSION}/pg-textsearch-v${PG_TEXTSEARCH_VERSION}-pg18-${TARGETARCH}.zip"; \
	echo "$sum  pgts.zip" | sha256sum -c -; \
	unzip pgts.zip; \
	apt-get install -y --no-install-recommends ./pg-textsearch-postgresql-18_*.deb; \
	apt-get purge -y --auto-remove curl unzip; \
	rm -rf /var/lib/apt/lists/* /tmp/*
USER 26
