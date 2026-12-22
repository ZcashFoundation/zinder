# Report a security vulnerability

Report vulnerabilities privately. Don't open a public issue or pull request, because either one tells everyone about the problem before a fix exists.

[**Report a vulnerability on GitHub**](https://github.com/ZcashFoundation/zinder/security/advisories/new). Only you and the maintainers can see the report.

If you can't use GitHub, email <security@zfnd.org>. The Zcash Foundation checks email less reliably, so use it only as a fallback. Encrypt the message with the PGP key in [Zebra's security policy](https://github.com/ZcashFoundation/zebra/blob/main/SECURITY.md#receiving-disclosures).

## What to report privately

Report anything that could let someone do one of the following:

- Make Zinder serve incorrect chain data, balances, or proofs that a client would accept.
- Read or change data they shouldn't have access to, including node credentials, database credentials, and private snapshots.
- Crash or exhaust a server with a small number of requests.
- Learn more about a wallet than the [privacy documentation](https://zinder.zfnd.org/docs/reference/wallet-privacy.html) says a server can see.
- Tamper with a release, container image, or signed snapshot.

For a vulnerability in the node, follow [Zebra's security policy](https://github.com/ZcashFoundation/zebra/blob/main/SECURITY.md) or contact the [Zakura maintainers](https://github.com/zakura-core/zakura). For other bugs, [open an issue](https://github.com/ZcashFoundation/zinder/issues/new).

## Before you report

Check that the problem affects the [newest release](https://github.com/ZcashFoundation/zinder/releases), including pre-releases, or the current `main` branch.

Test against your own server on Regtest or Testnet. Don't test against the Zcash Foundation's public servers, because other people's wallets depend on them.

## What to include

- The output of `zinder --version`, or the commit you built.
- The network, the preset, and whether you use RocksDB or PostgreSQL.
- Steps or code that reproduce the problem, and what an attacker gains.

Leave out seed phrases, spending keys, viewing keys, and passwords.

## What happens next

The maintainers work with you on a fix in the private report and agree on when to publish. If the vulnerability is in a published release, including a pre-release, they publish a GitHub security advisory that lists the affected versions and the fixed one. They credit you unless you ask them not to.
