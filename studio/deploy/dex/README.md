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

Admission requires an email or group match; empty lists deny everyone. Admitted
users still land in the **same** Vela tenant (one server-side `VELA_TENANT_KEY`),
but Studio isolates them per OIDC user: each conversation (`aggregateId`) and each
user-created scheduled task / artifact / skill / template is owned by the OIDC
`subject` recorded in the Studio PostgreSQL schema. Cross-user conversations,
request details, events, cancel, input and tools are all rejected (`404`), and
`GET /v1/requests` only returns the calling user's own conversations. This does not
dynamically map users to different Vela tenants. OIDC users cannot access Vela
administrator routes through the Studio BFF.

Use HTTPS for both Studio and Dex. Only local loopback development can opt into
HTTP with `STUDIO_OIDC_ALLOW_HTTP_LOOPBACK=true`. Cookies are HttpOnly and SameSite=Lax,
and Secure under HTTPS. The login callback origin comes from configuration, never
from forwarded request headers. Writes require the session CSRF token.

Route **all `/api/*` requests to the Studio BFF**, without stripping `/api`. Serve
the SPA for other routes. For Vite development set `STUDIO_AUTH_MODE=oidc` in the
Vite process as well. Routing `/api/v1/*` directly to Vela bypasses Studio's login
gate and is unsupported in OIDC mode. The BFF exposes only the `/v1/*` operations
Studio needs (agents, submit, request list/detail/events, cancel, input, tools) and
never acts as an arbitrary `/v1/*` proxy; API-key login and control-plane
administrator endpoints are unavailable.

## Two-user smoke verification

After deploying, log in as two different admitted users (separate browser profiles)
and verify isolation against the running cluster Dex:

1. User A starts a new chat, notes the conversation in the sidebar, sends a second
   message, and keeps the URL (`/session/<aggregateId>`).
2. In a private window, log in as User B. Open the same `/session/<aggregateId>`
   URL: the session must show as missing, not User A's messages.
3. User B's sidebar must not list User A's conversation; User B cannot continue,
   `cancel`, or `POST /api/v1/requests/<id>/input` against User A's request ids
   (all `404`).
4. User A can still continue their own conversation after re-login.
5. User B separately creates a second conversation; its `aggregateId` must differ
   from User A's and be invisible to User A.

Backend tests covering this isolation run with
`STUDIO_TEST_DATABASE_URL=postgresql://... npm test` (see `test/server/ownership.test.ts`).
Local loopback Dex is for development only and uses the test password database in
`deploy/dex/credentials.local.json` (never commit it); production must use a real
organization identity connector.

Logout revokes the Studio session only. It does not sign the user out of Dex or an
upstream identity provider; a subsequent login may use that provider's existing
SSO session. Configure the upstream connector in Dex to use a real organization
identity source. Do not use the local test password database for production.
