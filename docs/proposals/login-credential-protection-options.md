# Options for protecting login secrets in the front-end API

The front-end API's `SessionStore` (`crates/control-plane/front-end-api/src/auth/session_store.rs`) keeps every login secret — `Login { owner, secret }` — as a plain `String` in a `HashMap` for the life of the process, and verifies logins with direct string equality (`login.secret == secret`). Secrets enter through registration and are never dropped. Any heap or core dump of the process therefore yields every login secret at once.

This document is only about the secret material itself. The store-level questions (durability, replication, restart) are covered in `docs/proposals/in-memory-stores.md`, and the equivalent analysis for exchange API credentials is in `docs/proposals/exchange-credential-protection-options.md`.

## What constrains the options

Login secrets are verifiers. Nothing in the API ever needs to recover one; it only needs to answer whether a presented secret matches. That makes hashing viable, and storing plaintext is pure liability — unlike exchange API credentials, which must stay recoverable.

## Options

### Store only a salted hash

Hash each login secret at registration with a per-login salt and keep only the digest. Verification hashes the presented secret and compares digests in constant time (`subtle` is already in the workspace dependency set). These secrets are machine-minted, high-entropy strings, so a fast salted SHA-256 or a keyed HMAC is proportionate; Argon2id is the choice if they ever become user-chosen passwords. Refresh tokens in the same crate are already stored as SHA-256 digests, so the shape exists in the codebase.

- Pros: plaintext is never at rest; a heap or table disclosure yields nothing reversible; direct string equality disappears from the verification path; no new infrastructure.
- Cons: registration receives the secret exactly once and can never recover it; otherwise essentially none, because the data is a verifier.

### Vault custody

Keep login secrets in Vault like any other secret and verify by fetch-and-compare.

- Pros: one custody story for all secret material in the API.
- Cons: an external round trip on the login path; Vault is a poor fit for verifier-shaped data; fetch-and-compare still produces plaintext in memory at verify time.

### Memory hygiene

Zeroize the presented secret once verification completes.

- Pros: bounded improvement at trivial cost.
- Cons: meaningless while the stored copy stays plaintext, so it only rides along with hashing.

## What each option defends against

| Exposure | Salted hash | Vault custody |
| --- | --- | --- |
| Heap snapshot of the API process | presented secret only, at verify time | every stored secret in plaintext |
| Durable copies and backups | digests only | whatever Vault retains |
| Operator access to the backing store | digests | plaintext |
| Fully compromised process | cannot recover from digests | can fetch on demand |

## Recommendation

Salted hashing is the only option whose cons column is effectively empty: the secret is a verifier, the digest-only shape already exists in the crate, and it removes plaintext from the process entirely rather than shrinking its exposure. Vault custody and memory hygiene add little on their own; zeroizing the presented secret at verify time is worth doing as a rider on hashing.

## Combining the options

- Login secrets hashed at registration with a per-login salt, verified by constant-time digest comparison — never stored in plaintext.
- Zeroizing types around the presented secret so the only plaintext copy, at verify time, is scrubbed once verification finishes.
- If the store later moves to a durable system (per `docs/proposals/in-memory-stores.md`), the hashed form carries over unchanged: digests in the row, plaintext only on the wire during registration and verification.
