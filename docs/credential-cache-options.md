# End-user credential cache options

User credentials must live in Vault, be retrieved when needed, used, and immediately dropped.
They must never be cached.
Today three backend paths hold end-user credentials longer than that lifecycle.
This document describes why the duplication exists and the options for removing it.

## Current state

There are two caches of the same raw secrets, plus one cache of a derived credential.

- **Auth service** caches every `ApiToken`, including its secret, in a 10,000-entry positive LRU (plus a 1,000-entry negative LRU) behind the cached token store.
  A cache hit performs no Vault read; entries are trusted for 30 seconds (`AUTH_SERVICE_TOKEN_CACHE_FRESHNESS_SECS`) and are served for up to 60 seconds while Vault is unavailable (`AUTH_SERVICE_TOKEN_CACHE_MAX_STALE_SECS`), meaning a revoked token can keep authenticating from cache.
  This cache is on the hot path for authenticate, order signing, JWT issuance, and admin operations.
- **Portfolio service** embeds a second full auth stack with its own `VaultTokenStore` and cached token store, configured by the `PORTFOLIO_VAULT_*` and `PORTFOLIO_TOKEN_CACHE_*` variables with identical LRU semantics and defaults.
  This entire Vault, cache, replay, and usage-queue stack is used for exactly one operation: signing the canonical order bytes with the end-user token secret.
  JWT verification in portfolio service uses only the JWKS cache of public verification keys, which conforms to the lifecycle.
- **Runner** fetches the owner's JWT from the auth service once per invocation and reuses it for every order dispatch until 30 seconds before expiry, continuing to serve it while refreshes fail until actual expiry.
  The JWT is derived from the token secret and short-lived, but it is still retained and reused rather than retrieved per use and dropped.

## Root cause

The order-request signature is HMAC-SHA256 keyed with the end-user token secret.
Whoever signs or verifies an order needs that secret, which is precisely what drags Vault and a secret cache into portfolio service.
As long as order signatures are symmetric, some cache of the raw secret is unavoidable wherever signing happens.

## Options

### Option 1 — Centralize order signing in the auth service

Extend the existing authenticated HTTP server in the auth service with an order-signing endpoint backed by order-sign-for-token.
Portfolio service forwards the canonical order bytes there instead of embedding its own Vault-backed auth stack, and its auth configuration collapses to JWKS settings.

- Result: exactly one secret cache, inside the one service that must hold it.
  Portfolio service drops Vault, the duplicate LRU, and its duplicate Valkey replay and usage wiring; revocation semantics become single-sourced.
- Cost: one internal HTTP hop per order.
  The runner already depends on auth-service availability for JWT issuance, so no new class of dependency is introduced.
  No crypto or wire-format changes.

### Option 2 — Asymmetric order signatures

Replace the HMAC order signature with an Ed25519 signature produced by the auth service, which already has the Ed25519 stack and a JWKS endpoint.
Signing still happens in the auth service (per Option 1), but verification before delivery stays local in portfolio service using cached public keys.

- Result: end-user secrets exist only in the auth service and Vault.
  Portfolio service becomes structurally secret-free, with no per-order signing dependency for verification.
  The shared-secret design that forces duplication is removed rather than policed.
- Cost: the most invasive option.
  The signed order request format must migrate and the HMAC-verification and replay-commit path must be reworked.

### Option 3 — Drop the runner's JWT cache

Remove the runner's JWT cache and fetch a fresh JWT per dispatch (or per short burst), dropping it after the HTTP call.

- Result: the runner conforms to retrieve-use-drop.
  This is the cheapest change, but the two secret caches remain, and it adds a per-order fetch.
  Connection keep-alive mitigates the added fetch, matching today's refresh pattern.

### Option 4 — Shared external cache in Valkey

Move the token cache to Valkey so both services read one copy.

- Result: fewer caches, but raw secrets move into a new shared datastore, adding encryption, ACL, and eviction concerns.
  This keeps caching rather than retrieve-use-drop and puts Valkey on the critical auth path.
  Only justified if multi-instance scaling without per-pod caches becomes a requirement.

## Recommendation

Adopt Option 1 now and Option 2 as the follow-up.
Option 1 deletes the duplicated cache and portfolio service's entire Vault surface with no protocol changes, leaving one deliberate cache in the service that owns the secrets.
Option 2 then removes even the signing dependency and makes a single cache the only possible shape rather than a matter of policy.
Option 3 is orthogonal housekeeping that can land independently.
