# Private customer identity

## Components

- Run self-hosted Ory Hydra with private PostgreSQL and a stable private HTTPS issuer.
- Use Ory Kratos or an existing identity backend for user login and verified email.
- Provide a login and consent application that connects the identity backend to Hydra.
- Keep Hydra admin port 4445 reachable only by that application and operators.
- Route Hydra port 4444 through private TLS ingress. Do not publish either port to the internet.
- This directory does not deploy Kratos, a login UI, a mail service, or Ory Network.

## Container interface

- Use the pinned Hydra image and `hydra.yaml` for both migrations and the server.
- Set `ORY_DSN` to a private PostgreSQL DSN with TLS and a dedicated database.
- Set `ORY_SYSTEM_SECRET` from a persistent secret of at least 32 random characters.
- Set `OIDC_ISSUER` to the exact stable private HTTPS issuer, including any trailing slash.
- Set `ORY_LOGIN_URL` and `ORY_CONSENT_URL` to customer-owned login and consent routes.
- Run `docker compose -f deploy/cloudformation/ory/compose.yaml up -d` after connecting private database and TLS networks.
- The compose network has no published ports or external routing. Attach the database and private TLS proxy explicitly.
- Set `OIDC_AUDIENCE` and `ORY_REDIRECT_URI` before running the bootstrap profile once.
- Run `docker compose -f deploy/cloudformation/ory/compose.yaml run --rm bootstrap` to register the public PKCE client.
- Bootstrap refuses an existing client ID rather than overwriting its registered callbacks.
- Readiness is `/health/ready` on Hydra port 4445. Migration must finish before serving requests.

## Tracker interface

- Set `AUTH_REQUIRED=true` and keep Descope configuration unset.
- Keep `SELF_HOSTED_AUTH_FILE` configured for explicit customer-local requester and service keys.
- Set `OIDC_ISSUER`, `OIDC_AUDIENCE`, `OIDC_JWKS_URL`, and `OIDC_PRINCIPALS_FILE` together.
- Point `OIDC_JWKS_URL` at the private issuer's `/.well-known/jwks.json` endpoint.
- Mount the operator-owned principal mapping read-only. It must name the same organization as the local key file.
- Bind each immutable Hydra subject to one verified email and either `reader` or `runner`.
- A reader can use GET and HEAD routes. A runner can mutate resources and start runs in the bound organization.
- Tenant and role claims in tokens do not grant permissions. The operator mapping owns both.
- The consent application must put `email` and boolean `email_verified` in `session.access_token` after checking the identity backend.
- Grant only the registered Tracker audience and the `valkyrie` scope to approved clients and users.
- Tracker checks the resulting signed `ext.email` and `ext.email_verified` claims against the subject binding.
- Tracker accepts only RS256 access tokens and checks signature, issuer, audience, expiry, issued-at and optional not-before.
- URLs require HTTPS. HTTP is accepted only on literal loopback or `localhost` for local tests.
- Subject identity is derived from both issuer and subject, not from mutable email.
- Subject removal takes effect on the next request. Signing-key cache lifetime is 60 seconds.
- Access tokens expire after five minutes. Individual token revocation needs introspection, which is not implemented here.

## Administration and client scope

- Keep local key provisioning, rotation and revocation on the customer operator's file or secret mount.
- Use the existing customer bootstrap key-file contract. Never send a local key as a bearer token.
- Requester starts still use an approved local access key and `valkyrie whoami` on the same Tracker.
- OIDC implements bearer API authentication and `/auth/me`, not a new `valkyrie login` device flow.
- Hosted Descope login, organization management and token creation remain hosted-only.
- OIDC authorization-code login needs the customer login and consent application. It is not provided or live-proven here.

## Official references

- [Hydra production configuration](https://www.ory.com/docs/hydra/self-hosted/production)
- [JWT access tokens and custom claims](https://www.ory.com/docs/oauth2-oidc/jwt-access-token)
- [Login and consent boundary](https://www.ory.com/docs/hydra/login-consent-flow)
- [Pinned Hydra configuration schema](https://github.com/ory/hydra/blob/v2.3.0/.schema/config.schema.json)
