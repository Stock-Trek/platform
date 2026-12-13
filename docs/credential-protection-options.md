# Options for protecting credentials in the front-end API

The front-end API holds two kinds of long-lived plaintext secrets in process memory:

- **Exchange API credentials.** `AccountStore` (`crates/control-plane/front-end-api/src/accounts/account_store.rs`) keeps `Credentials { api_key, api_secret }` as plain `String`s inside each linked `AccountRow`. They enter through link and replace-credentials, are read by validate, and persist until unlink.
- **Login secrets.** `SessionStore` (`crates/control-plane/front-end-api/src/auth/session_store.rs`) keeps `Login { owner, secret }` as a plain `String` in a `HashMap` for the life of the process, and verifies logins with direct string equality.

The store-level questions (durability, replication, restart) for both stores are covered in `docs/in-memory-stores.md`. This document is only about the secret material itself: the realistic options for not holding plaintext, and what each option does and does not buy.

## The two secrets are not alike

Exchange API credentials must remain recoverable. Their purpose is to sign requests to the exchange, so any option that keeps only a digest of them is disqualified. The real choice is who holds the plaintext and when it is decrypted.

Login secrets are verifiers. Nothing in the API ever needs to recover one; it only needs to answer whether a presented secret matches. That makes hashing viable, and storing plaintext is pure liability.

## Options: exchange API credentials

### Vault custody

Write the credentials into Vault at link and replace time; the account row keeps a reference (path and version) instead of the material. Validation and future trading flows fetch the credential from Vault at the moment of use. The platform already runs Vault, and auth-service has a working KV client for it.

- Pros: purpose-built secret custody with versioning, audit, and deletion; plaintext is never resident in the API's heap beyond the instant of use; credentials can be rotated without the client re-submitting them.
- Cons: Vault becomes availability-critical on the validate and trading paths; every use pays a network round trip; the store's synchronous in-memory design would have to fetch out-of-band, or the consumption side has to own the fetch.

### Envelope encryption inside the existing store

Keep the store structure, but `AccountRow` holds ciphertext only: credentials are sealed with AES-256-GCM under a data key that is itself wrapped by AWS KMS, or by a master key held in Vault or SSM. Plaintext exists only transiently, during link, replace, and validate.

- Pros: no plaintext at rest anywhere the row lives; every decrypt is auditable and revocable in KMS; the latency cost lands only on the three operations that touch credentials; nothing else about the store's API shape needs to change.
- Cons: decrypted plaintext still exists in process memory while in use, so this defends against at-rest exposure and casual heap reads, not against a fully compromised process, which can request more decryptions; key management becomes a hard dependency; a master key that lives in an environment variable beside the process adds little over plaintext.

### Durable encrypted store

Move account rows to DynamoDB with a customer-managed KMS key, credentials as an encrypted attribute (the direction already proposed for this store in `docs/in-memory-stores.md`). Label uniqueness maps onto a conditional write.

- Pros: fixes the durability and replication defect and the plaintext-at-rest defect in one move; operators, snapshots, and backups see ciphertext; uses infrastructure the platform already runs.
- Cons: the widest change of the three; plaintext still transits process memory on every link, replace, and validate; consuming the credentials for signing still needs Vault custody or per-use decryption on top.

### Memory hygiene (defense-in-depth with any of the above)

Wrap credential material in zeroizing types (for example `secrecy` or `zeroize`), forbid `Debug` and `Clone` on secrets, and reconstruct plaintext only at the point of use.

- Pros: shrinks the window and the number of plaintext copies wherever plaintext must exist; cheap to apply; complements every option above.
- Cons: not a standalone fix; Rust cannot guarantee every copy and move is wiped, so a heap snapshot taken mid-use still exposes the material.

## Options: login secrets

### Store only a salted hash

Hash each login secret at registration with a per-login salt and keep only the digest. Verification hashes the presented secret and compares digests in constant time (`subtle` is already in the workspace dependency set). These secrets are machine-minted, high-entropy strings, so a fast salted SHA-256 or a keyed HMAC is proportionate; Argon2id is the choice if they ever become user-chosen passwords. Refresh tokens in the same crate are already stored as SHA-256 digests, so the shape exists in the codebase.

- Pros: plaintext is never at rest; a heap or table disclosure yields nothing reversible; direct string equality disappears from the verification path.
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

| Exposure | Vault custody | Envelope encryption | Hashed login secrets |
| --- | --- | --- | --- |
| Heap snapshot of the API process | plaintext only during use | plaintext only during use | presented secret only, at verify time |
| Durable copies and backups | no plaintext ever | ciphertext only | digests only |
| Operator access to the backing store | no plaintext | ciphertext | digests |
| Fully compromised process | can fetch on demand | can request decryptions | cannot recover from digests |

## Where the key lives decides what encryption buys

For the exchange-credential options that encrypt, the custody of the key is the real security boundary:

- **Key beside the process** (environment variable, local file): protects at-rest copies and casual memory reads; a compromised process reads the key too. Marginal over plaintext.
- **KMS-held key** (data keys, per-use unwrap): adds an auditable, revocable boundary; a compromised process can still obtain decryptions until the key policy is changed.
- **Vault-held master key**: the same boundary plus versioning and rotation; the API must fetch keys like any other Vault client.

## Combining the options

The options are not exclusive; a coherent end state composes them:

- Login secrets hashed, never stored in plaintext. Cheap, strictly better, and requires no new infrastructure.
- Exchange credentials under a single custody decision: either Vault holds them and the API holds references, or the API holds ciphertext with the key in KMS or Vault.
- Zeroizing types around every place plaintext must exist, whichever custody is chosen.
- If the stores also move to a durable system (DynamoDB or Valkey per `docs/in-memory-stores.md`), the custody decision carries over unchanged: references or ciphertext in the row, plaintext only at the point of use.
