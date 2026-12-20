# Studio + Dex

Studio uses `openid-client` for OIDC discovery and Authorization Code + PKCE (S256).
The BFF validates state, nonce and ID tokens. Browser-bound login flows expire after
10 minutes and are consumed once. PostgreSQL stores opaque session hashes with an
8-hour expiry. Provider tokens and the Vela tenant key are never sent to the browser.

## Local instance

The configured development Dex is available at http://localhost:5556/dex and Studio
at http://localhost:5175. Dex uses its own persisted development identity database;
Studio business data remains in PostgreSQL. This is an isolated local login account,
not a connection to a company identity provider.

Local credentials are in `deploy/dex/credentials.local.json`. Read that file locally;
do not commit or publish it. Dex config is in `deploy/dex/config.local.json`; BFF and
Vite settings are in `.env.oidc.local`. These files are ignored by git.

Start BFF and Vite from `studio/`:

```sh
node --env-file=.env.oidc.local server/index.ts
node --env-file=.env.oidc.local node_modules/vite/bin/vite.js --port 5175 --strictPort
```

Restart the development identity provider with `docker start vela-studio-dex`.
The container is bound only to loopback and stores its database in the
`vela-studio-dex-data` Docker volume. Its image is pinned to the v2.42.0 digest.

## New deployment

Configure Dex with a persistent store, an upstream identity connector, and a
confidential static client. Set its exact redirect URI to:

```
https://studio.example.com/api/auth/oidc/callback
```

Provide the BFF with:

- `STUDIO_OIDC_ISSUER`: exact Dex issuer URL, including `/dex` if configured.
- `STUDIO_OIDC_CLIENT_ID` and `STUDIO_OIDC_CLIENT_SECRET`.
- `STUDIO_PUBLIC_URL`: browser-visible Studio origin.
- `STUDIO_VELA_TENANT_ID` and server-side `VELA_TENANT_KEY`: one Vela tenant per deployment.
- `STUDIO_OIDC_ALLOWED_EMAILS`: comma-separated, exact verified email addresses.
- `STUDIO_OIDC_ALLOWED_GROUPS`: comma-separated, exact Dex group names.

In the Kubernetes deployment these settings are injected at runtime rather than
baked into the image: the non-secret keys (issuer, client id, public URL, auth
mode, allowed emails/groups) go in the `studio-bundle` ConfigMap (flat JSON env
map), while `STUDIO_OIDC_CLIENT_SECRET` and `VELA_TENANT_KEY` stay in Secret
`studio-secrets`. See `../kubernetes/README.md`.

Admission requires an email or group match; empty lists deny everyone. All admitted
users share the configured tenant's resources and conversations. This does not
provide per-user resource isolation or dynamically map users to different tenants.
OIDC users cannot access Vela administrator routes through the Studio BFF.

Use HTTPS for both Studio and Dex. Only local loopback development can opt into
HTTP with `STUDIO_OIDC_ALLOW_HTTP_LOOPBACK=true`. Cookies are HttpOnly and SameSite=Lax,
and Secure under HTTPS. The login callback origin comes from configuration, never
from forwarded request headers. Writes require the session CSRF token.

Route **all `/api/*` requests to the Studio BFF**, without stripping `/api`. Serve
the SPA for other routes. For Vite development set `STUDIO_AUTH_MODE=oidc` in the
Vite process as well. Routing `/api/v1/*` directly to Vela bypasses Studio's login
gate and is unsupported in OIDC mode. Only `/api/v1/*` tenant APIs are proxied;
API-key login and control-plane administrator endpoints are unavailable.

Logout revokes the Studio session only. It does not sign the user out of Dex or an
upstream identity provider; a subsequent login may use that provider's existing
SSO session. Configure the upstream connector in Dex to use a real organization
identity source. Do not use the local test password database for production.
