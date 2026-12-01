#!/usr/bin/env bash
# Create the gateway secrets for the Feature Retrieval API:
#   - feature-api-basic-auth : htpasswd (basic auth, item 5)
#   - feature-api-tls        : self-signed cert for api.fraud.local (HTTPS, item 6)
#
# Credentials are read from the environment (or a local .env), NEVER hard-coded,
# and are appended to .env (gitignored) for your own reference — this script does
# not print the password. See docs/deploy/nginx_ingress.md.
set -euo pipefail

NAMESPACE="ml-serving"
DOMAIN="api.fraud.local"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
ENV_FILE="${REPO_ROOT}/.env"

# Load existing .env if present so re-runs reuse the same credentials.
if [[ -f "${ENV_FILE}" ]]; then
  set -a; # shellcheck disable=SC1090
  source "${ENV_FILE}"; set +a
fi

GATEWAY_API_USER="${GATEWAY_API_USER:-fraud_api}"
# Generate a random password only if one is not already set.
GATEWAY_API_PASSWORD="${GATEWAY_API_PASSWORD:-$(openssl rand -base64 18)}"

# --- basic auth secret (htpasswd, apr1) ---
HTPASSWD="${GATEWAY_API_USER}:$(openssl passwd -apr1 "${GATEWAY_API_PASSWORD}")"
kubectl -n "${NAMESPACE}" create secret generic feature-api-basic-auth \
  --from-literal=auth="${HTPASSWD}" \
  --dry-run=client -o yaml | kubectl apply -f -

# --- TLS secret (self-signed cert for the domain) ---
CERT_DIR="$(mktemp -d)"
openssl req -x509 -nodes -newkey rsa:2048 -days 365 \
  -keyout "${CERT_DIR}/tls.key" -out "${CERT_DIR}/tls.crt" \
  -subj "/CN=${DOMAIN}/O=fraud-detection" \
  -addext "subjectAltName=DNS:${DOMAIN}" >/dev/null 2>&1
kubectl -n "${NAMESPACE}" create secret tls feature-api-tls \
  --cert="${CERT_DIR}/tls.crt" --key="${CERT_DIR}/tls.key" \
  --dry-run=client -o yaml | kubectl apply -f -
rm -rf "${CERT_DIR}"

# Persist credentials to .env (do not echo the value to the terminal).
if ! grep -q '^GATEWAY_API_USER=' "${ENV_FILE}" 2>/dev/null; then
  {
    echo ""
    echo "# NGINX gateway basic-auth for the Feature Retrieval API"
    echo "GATEWAY_API_URL=https://${DOMAIN}"
    echo "GATEWAY_API_USER=${GATEWAY_API_USER}"
    echo "GATEWAY_API_PASSWORD=${GATEWAY_API_PASSWORD}"
  } >> "${ENV_FILE}"
fi

echo "Created secrets feature-api-basic-auth + feature-api-tls in ${NAMESPACE}."
echo "Basic-auth user: ${GATEWAY_API_USER} (password stored in .env, not printed)."
