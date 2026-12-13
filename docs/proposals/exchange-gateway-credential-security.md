# Exchange-gateway credential security

Options for reducing the exposure of exchange API credentials held by the portfolio connector in exchange-gateway, following the investigation that found `PortfolioAccounts` keeps every credential in plaintext process memory for the life of the process.

## What is exposed today

The in-memory map is the finding, but it sits in a flow that amplifies it. The full path, with file references:

| Stage | Location | Exposure |
| --- | --- | --- |
| Secret entry | `crates/foundation/exchange-types/src/binance/portfolio/credentials.rs` (`PORTFOLIO_BINANCE_CREDENTIALS`) | Full credential JSON (api key + secret) in a plaintext environment variable. Environment blocks are readable by anything that can inspect the process (`/proc/<pid>/environ`) and leak through manifests, shell history, and CI logs. |
| Credential store | `crates/integrations/exchange-gateway/src/connector/portfolio/portfolio_accounts.rs` | `RwLock<BTreeMap<(CexId, AccountId), ApiKeyCredentials>>` populated at startup and kept for the process lifetime. A heap or core dump yields every secret at once. |
| Lookup | `PortfolioCredentialSource::credentials` (returns `ApiKeyCredentials` by value) | Each session start `.clone()`s the full credential out of the map, creating a second plaintext copy. |
| Propagation | `exchange_portfolio.rs` (`PortfolioAuthContext::new(credentials.clone(), …)`), `binance/portfolio/credential_provider.rs` (`BinanceCredentialProvider` keeps its own copy), `signer.rs` (`Signer::try_new` clones the api key and converts the secret into key material) | One lookup fans out into several additional long-lived plaintext copies across session objects. |
| Removal | `PortfolioConnectorConfig::remove_account` | Returns the removed credential to the caller, producing yet another copy that callers must drop. |

Partial mitigations already present: `secret` is a `SecretString` (zeroized on drop), and `ApiKeyCredentials` deliberately has no `Debug`/`Display`. The `api_key` field is a plain `String` — the api key is sent in request headers, so it is the lesser secret, but it still identifies the account and should not circulate freely.

The ownership stream (portfolio-registry) carries account identity only, never secrets, so the map cannot be rebuilt from an external authority today: the environment variable is the secret's system of record. That is why every option below starts at the source, not the map.

## Options

### 1. Stop copying secrets through the lookup path

In-process hardening with no new infrastructure.

- Change `PortfolioCredentialSource` to hand out an opaque per-account artifact built once at insertion — a `Signer`/`Encryptor` or a session-auth factory — instead of a cloned `ApiKeyCredentials`. Signing material is derived once and the raw credential is dropped immediately.
- Wrap `api_key` in `SecretString` so both halves are scrubbed on drop.
- Make removal destructive: `remove_account` erases the entry and returns nothing.
- Scope session objects to hold signing handles, not credentials, so reconnects do not need fresh plaintext.

Pros: small, local diff across a handful of files; removes the per-session clone and most long-lived duplicates; keeps current deployment untouched.
Cons: does not remove the plaintext from memory — the map still holds every secret for the process lifetime; the derived signing keys for ECDSA/Ed25519/RSA live in non-zeroizing types, so derived-key exposure replaces raw-secret exposure.
Effort: low.

### 2a. Move the source of truth to SSM Parameter Store

Fetch credentials at startup from SSM instead of an environment variable, exactly as the backfiller already does (`crates/data-plane/backfiller/src/config.rs`, `SsmSecrets::load` with per-exchange parameter names and a load deadline).

Pros: existing in-platform pattern with working code to copy; removes plaintext secrets from env, manifests, and CI logs; SSM handles at-rest encryption, versioning, and audit; parameters can be rotated without redeploying the manifest.
Cons: the gateway still ends up with the same plaintext map in memory after fetch — this fixes the source, not the cache; startup now depends on AWS availability; per-account parameters need naming conventions and IAM scoping so a gateway replica only reads the exchanges it serves.
Effort: low–medium.

### 2b. Move the source of truth to Vault

Same startup fetch, but from Vault, as auth-service already does (`vault_client` patterns in `crates/auth-plane/auth-service`).

Pros: strongest manager-level control — leases with TTL, renewal, explicit revocation, and an audit log; a leaked credential can be revoked centrally within seconds; consistent with the conclusion already recorded in `in-memory-stores.md` ("the long-term fix is Vault-backed credentials, not a different cache").
Cons: same residual exposure as 2a — the runtime map still holds plaintext; Vault becomes a startup dependency for the data plane; needs auth bootstrap (Kubernetes/AppRole) and lease-renewal machinery that the gateway does not have yet.
Effort: medium.

### 3. Injected short-lived files (Vault Agent or SSM sidecar)

A sidecar renders credentials to a tmpfs file next to the process; the gateway reads the file at startup, wipes it after load, and never receives an environment variable. Rotation is re-render plus restart or reload.

Pros: smallest code change of the manager-backed options (swap the env-var parse for a file parse); secrets never appear in env blocks or manifests; the file lives on tmpfs and can be removed after load, shrinking the static exposure window; compatible with either Vault or SSM as the backend.
Cons: plaintext still lands in the in-memory map; adds deployment machinery (agent containers, templates, permissions) to every gateway replica; reload semantics need care or rotation still means restart.
Effort: medium (mostly infra, little code).

### 4. Envelope-encrypt the in-memory map

Wrap the map's values with a key fetched at startup (from Vault/SSM/KMS) and decrypt per use, so the heap no longer contains all secrets at rest simultaneously.

Pros: a core dump or heap scrape no longer directly yields credentials; composes with options 1–3 as defense in depth.
Cons: an attacker who can read the heap can also read the wrapping key from the same process, so this mainly helps against offline dump exfiltration, not live compromise; decryption on every session start adds a small hot-path cost; the complexity is real (key rotation, re-encryption on account updates).
Effort: medium.

### 5. Keep raw secrets out of the gateway entirely (signing broker)

The gateway never holds API secrets. It builds canonical requests and hands them to a dedicated signing service (sidecar or separate plane) that holds the credentials and returns signatures.

Pros: strongest isolation — gateway crash dumps, heap, and memory are clean by construction; credentials are confined to one hardened component that can run on separate hardware/zone with its own hardening; centralized rotation and revocation for every consumer (gateway, backfiller, future order entry).
Cons: largest change in the set — a new service, its deployment, and its API; every signed exchange request gains a hop (latency and a new availability coupling on the hot path); per-exchange signing quirks (HMAC vs RSA vs ECDSA, timestamp and body serialization) must be encoded in the broker's contract; the broker becomes the highest-value target and must be hardened accordingly.
Effort: high.

### 6. Runtime hardening around whichever option is chosen

- Disable swap (or use encrypted swap) on gateway hosts — swap writes are the cheapest plaintext leak.
- Disable core dumps for the gateway binary (or pipe them somewhere credentials are scrubbed).
- Drop `ptrace` and similar capabilities so a compromised sibling process cannot inspect the gateway.
- Pin the credentials map pages with `mlock` if option 1 or 2 is taken, so they cannot be paged out.
- Keep the gateway image minimal and rootless.

Pros: cheap, orthogonal, benefits every other option.
Cons: protects against a subset of threats only; `mlock` in a multi-threaded tokio runtime needs care and only covers the pinned pages.
Effort: low.

## Recommendation

Stage the work; the exposure is cumulative, so partial adoption still helps.

1. **Now — options 1, 2a, 6.** Cut the copy fan-out (opaque signing handles, destructive removal, `SecretString` api key), replace the environment variable with an SSM fetch using the backfiller's proven pattern, and apply the runtime hardening. This removes the plaintext source of record, shrinks the number of plaintext copies from many to one per process, and costs little.
2. **Next — option 2b or 3.** Once the source of record is external, move to Vault-backed credentials (fetch with leases, or injected short-lived files) to gain revocation and audit. This is the endpoint `in-memory-stores.md` already points at.
3. **Later — option 4 if dump exfiltration stays in the threat model; option 5 only if** the platform needs secrets isolated from the data plane outright (for example, before enabling order entry, where the blast radius of a leaked trading key is materially worse).
