#!/bin/sh
set -eu

: "${OIDC_AUDIENCE:?Set the Tracker resource audience}"
: "${ORY_REDIRECT_URI:?Set the registered PKCE client callback}"

exec hydra create oauth2-client \
  --endpoint http://hydra:4445 \
  --id valkyrie-oidc \
  --name Valkyrie \
  --grant-type authorization_code,refresh_token \
  --response-type code \
  --scope openid,email,profile,offline_access,valkyrie \
  --audience "$OIDC_AUDIENCE" \
  --redirect-uri "$ORY_REDIRECT_URI" \
  --subject-type public \
  --token-endpoint-auth-method none \
  --access-token-strategy jwt \
  --quiet
