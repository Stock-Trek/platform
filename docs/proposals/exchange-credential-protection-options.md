# Options for protecting exchange API credentials in the front-end API

The front-end API's `AccountStore` (`crates/control-plane/front-end-api/src/accounts/account_store.rs`) keeps every linked account's exchange API credentials — `Credentials { api_key, api_secret }` — as plain `String`s inside `AccountRow.credentials: Option<Credentials>`, in a `Mutex<Vec<AccountRow>>` for as long as the account stays linked. Credentials enter through link and replace-credentials, are read by validate, and are only dropped at unlink. Any heap or core dump of the process therefore yields every account's exchange secret at once.

This document is only about the secret material itself. The store-level questions (durability, replication, restart) are covered in `docs/proposals/in-memory-stores.md`, and the equivalent analysis for login secrets is in `docs/proposals/login-credential-protection-options.md`.

## What constrains the options

Exchange API credentials must remain recoverable: their purpose is to sign requests to the exchange, so any option that keeps only a digest of them is disqualified. The real choice is who holds the plaintext and when it is decrypted.

## Options

### Vault custody

Write the credentials into Vault at link and replace time; the account row keeps a reference (path and version) instead of the material. Validation and future trading flows fetch the credential from Vault at the moment of use. The platform already runs Vault, and auth-service has a working KV client for it.

- Pros: purpose-built secret custody with versioning, audit, and deletion; plaintext is never resident in the API's heap beyond the instant of use; credentials can be rotated without the client re-submitting them.
- Cons: Vault becomes availability-critical on the validate and trading paths; every use pays a network round trip; the store's synchronous in-memory design would have to fetch out-of-band, or the consumption side has to own the fetch.

### Envelope encryption inside the existing store

Keep the store structure, but `AccountRow` holds ciphertext only: credentials are sealed with AES-256-GCM under a data key that is itself wrapped by AWS KMS, or by a master key held in Vault or SSM. Plaintext exists only transiently, during link, replace, and validate.

- Pros: no plaintext at rest anywhere the row lives; every decrypt is auditable and revocable in KMS; the latency cost lands only on the three operations that touch credentials; nothing else about the store's API shape needs to change.
- Cons: decrypted plaintext still exists in process memory while in use, so this defends against at-rest exposure and casual heap reads, not against a fully compromised process, which can request more decryptions; key management becomes a hard dependency; a master key that lives in an environment variable beside the process adds little over plaintext.

### Durable encrypted store

Move account rows to DynamoDB with a customer-managed KMS key, credentials as an encrypted attribute (the direction already proposed for this store in `docs/proposals/in-memory-stores.md`). Label uniqueness maps onto a conditional write.

- Pros: fixes the durability and replication defect and the plaintext-at-rest defect in one move; operators, snapshots, and backups see ciphertext; uses infrastructure the platform already runs.
- Cons: the widest change of the three; plaintext still transits process memory on every link, replace, and validate; consuming the credentials for signing still needs Vault custody or per-use decryption on top.

### Memory hygiene (defense-in-depth with any of the above)

Wrap credential material in zeroizing types (for example `secrecy` or `zeroize`), forbid `Debug` and `Clone` on secrets, and reconstruct plaintext only at the point of use.

- Pros: shrinks the window and the number of plaintext copies wherever plaintext must exist; cheap to apply; complements every option above.
- Cons: not a standalone fix; Rust cannot guarantee every copy and move is wiped, so a heap snapshot taken mid-use still exposes the material.

## What each option defends against

| Exposure | Vault custody | Envelope encryption |
| --- | --- | --- |
| Heap snapshot of the API process | plaintext only during use | plaintext only during use |
| Durable copies and backups | no plaintext ever | ciphertext only |
| Operator access to the backing store | no plaintext | ciphertext |
| Fully compromised process | can fetch on demand | can request decryptions |

## Where the key lives decides what encryption buys

For the options that encrypt, the custody of the key is the real security boundary:

- **Key beside the process** (environment variable, local file): protects at-rest copies and casual memory reads; a compromised process reads the key too. Marginal over plaintext.
- **KMS-held key** (data keys, per-use unwrap): adds an auditable, revocable boundary; a compromised process can still obtain decryptions until the key policy is changed.
- **Vault-held master key**: the same boundary plus versioning and rotation; the API must fetch keys like any other Vault client.

## Combining the options

The options are not exclusive; a coherent end state composes them:

- Exchange credentials under a single custody decision: either Vault holds them and the API holds references, or the API holds ciphertext with the key in KMS or Vault.
- Zeroizing types around every place plaintext must exist, whichever custody is chosen.
- If the store also moves to a durable system (DynamoDB per `docs/proposals/in-memory-stores.md`), the custody decision carries over unchanged: references or ciphertext in the row, plaintext only at the point of use.
