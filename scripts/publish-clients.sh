#!/usr/bin/env bash
# Generates and publishes typed Delphi clients + OpenAPI 3.0.3 spec to the
# GitLab Package Registry on tagged releases (vX.Y.Z).
#
# Publishes:
#   1. Generic Package Registry: delphi-openapi/<ver>/openapi-3.0.json
#   2. GitLab npm Registry:      @so/delphi-client@<ver>
#   3. GitLab PyPI Registry:     delphi-client==<ver>
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VER="${1:-${CI_COMMIT_TAG#v}}"
if [[ -z "$VER" ]]; then
  echo "usage: $0 <semver> (or set CI_COMMIT_TAG=vX.Y.Z)" >&2
  exit 1
fi

: "${CI_API_V4_URL:?CI_API_V4_URL required}"
: "${CI_PROJECT_ID:?CI_PROJECT_ID required}"
: "${CI_JOB_TOKEN:?CI_JOB_TOKEN required}"

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

SPEC="$ROOT/api/openapi-3.0.json"
if [[ ! -f "$SPEC" ]]; then
  echo "missing $SPEC — generate via cmd/delphi --dump-openapi-30 first" >&2
  exit 1
fi

echo "==> [1/3] Publishing OpenAPI 3.0.3 spec to GitLab Generic Package Registry (v${VER})"
curl --fail --silent --show-error \
  --header "JOB-TOKEN: ${CI_JOB_TOKEN}" \
  --upload-file "$SPEC" \
  "${CI_API_V4_URL}/projects/${CI_PROJECT_ID}/packages/generic/delphi-openapi/${VER}/openapi-3.0.json"

echo "==> [2/3] Generating & publishing @so/delphi-client@${VER} to GitLab npm Registry"
mkdir -p "$WORK/ts/src"
openapi-typescript "$SPEC" -o "$WORK/ts/src/schema.d.ts"
cat > "$WORK/ts/src/index.ts" <<'TS'
import createClient, { type ClientOptions } from "openapi-fetch";
import type { paths, components, operations } from "./schema";

export type { paths, components, operations };

export function createDelphiClient(options: ClientOptions) {
  return createClient<paths>(options);
}
TS
cat > "$WORK/ts/package.json" <<JSON
{
  "name": "@so/delphi-client",
  "version": "${VER}",
  "description": "Typed TypeScript client for Delphi (Aether Search, RAG, Graph, and Recommend)",
  "type": "module",
  "main": "./src/index.ts",
  "types": "./src/schema.d.ts",
  "exports": {
    ".": {
      "types": "./src/schema.d.ts",
      "default": "./src/index.ts"
    }
  },
  "dependencies": {
    "openapi-fetch": "^0.13.0"
  }
}
JSON
NPM_HOST="${CI_API_V4_URL#https://}"
NPM_HOST="${NPM_HOST#http://}"
cat > "$WORK/ts/.npmrc" <<NPMRC
@so:registry=${CI_API_V4_URL}/projects/${CI_PROJECT_ID}/packages/npm/
//${NPM_HOST}/projects/${CI_PROJECT_ID}/packages/npm/:_authToken=${CI_JOB_TOKEN}
NPMRC
(cd "$WORK/ts" && npm publish --registry="${CI_API_V4_URL}/projects/${CI_PROJECT_ID}/packages/npm/")

echo "==> [3/3] Generating & publishing delphi-client==${VER} to GitLab PyPI Registry"
cat > "$WORK/py-config.yaml" <<YAML
project_name_override: delphi-client
package_name_override: delphi_client
package_version_override: "${VER}"
YAML
openapi-python-client generate \
  --path "$SPEC" \
  --config "$WORK/py-config.yaml" \
  --output-path "$WORK/python" \
  --overwrite
(
  cd "$WORK/python"
  uv build
  UV_PUBLISH_URL="${CI_API_V4_URL}/projects/${CI_PROJECT_ID}/packages/pypi" \
  UV_PUBLISH_USERNAME="gitlab-ci-token" \
  UV_PUBLISH_PASSWORD="${CI_JOB_TOKEN}" \
    uv publish
)

echo "Published delphi-openapi/${VER}, @so/delphi-client@${VER}, and delphi-client==${VER}!"
