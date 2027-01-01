# Publication security review

Publication scope is this repository only, with fresh history. The original
private workspace, runtime evidence, archives, credentials, operational screenshots
and databases are not included. Ignore rules are supplementary, not the removal
mechanism: confidential material was excluded before repository creation.

The publication review checks every intended text file for known local credential
values without disclosing them, private infrastructure identifiers, non-generic
IP addresses, personal paths/emails, private-key markers and credential-bearing
database URLs. Genuine included screenshots were visually reviewed: they show
public market monitoring/service status, no account keys, balances or real trades.
Their hashes are recorded in the publication manifest.

The original workspace contained plaintext credential material. No external
disclosure is established by this review. Revoke/rotate any original credentials
if they or their backups were shared outside trusted storage; their values are
never included in the report or repository.

Fresh-history object/ref verification is recorded in the private publication
receipt. No original private history, remote refs or old commit objects are reused.
The manifest covers files except itself, avoiding a circular hash definition.

Limits: pattern/exact-known-value scans cannot prove absence of all secrets;
public source disclosure is owner-authorised, not an independent ownership/legal
opinion. Dependency metadata is inventoried separately; vulnerability and full
legal review remain outstanding. No original server was contacted or restarted.
