#!/usr/bin/env bash
# Exchanges a Buildkite OIDC token for a short-lived Artifactory access token (CI platform's pattern, CICD-3391).
# Source this file on the Buildkite agent (not inside the builder image, which has no buildkite-agent) and call
#   ARTIFACTORY_TOKEN="$(fetch_artifactory_token_oidc)"
# Prints only the access token on stdout; errors go to stderr. The token is never echoed or put in a command line.
#
# Overrides (defaults match the CI platform's setup):
#   JFROG_URL, JFROG_OIDC_PROVIDER, JFROG_OIDC_AUDIENCE

fetch_artifactory_token_oidc() {
  local jfrog_url="${JFROG_URL:-https://affirmprod.jfrog.io}"
  local provider="${JFROG_OIDC_PROVIDER:-buildkite-affirmprod}"
  local audience="${JFROG_OIDC_AUDIENCE:-${jfrog_url}}"
  local oidc_token
  local exchange_body
  local exchange_response
  local token

  if ! command -v buildkite-agent >/dev/null 2>&1 || ! command -v curl >/dev/null 2>&1; then
    echo "artifactory-auth: buildkite-agent and curl are required for the OIDC token exchange" >&2
    return 1
  fi

  if ! oidc_token="$(buildkite-agent oidc request-token --audience "$audience" 2>&1)"; then
    echo "artifactory-auth: failed to request a Buildkite OIDC token: $oidc_token" >&2
    return 1
  fi

  exchange_body="$(printf '{"grant_type":"urn:ietf:params:oauth:grant-type:token-exchange","subject_token_type":"urn:ietf:params:oauth:token-type:id_token","subject_token":"%s","provider_name":"%s"}' \
    "$oidc_token" "$provider")"
  if ! exchange_response="$(printf '%s' "$exchange_body" | curl --silent --show-error \
    --request POST "${jfrog_url}/access/api/v1/oidc/token" \
    --header 'Content-Type: application/json' \
    --data-binary @- 2>&1)"; then
    echo "artifactory-auth: JFrog OIDC token exchange request failed: $exchange_response" >&2
    return 1
  fi

  token="$(printf '%s' "$exchange_response" | sed -n 's/.*"access_token"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | tr -d '\r\n')"
  if [ -z "$token" ]; then
    echo "artifactory-auth: JFrog OIDC token exchange returned no access_token: $exchange_response" >&2
    return 1
  fi

  printf '%s' "$token"
}
