# Contact the maintainers

<!-- description: Ask a question, report a bug or a public server problem, or send a private security report to the Zinder maintainers. -->

The Zinder maintainers work on GitHub. Choose the option that matches what you need.

## Ask a question or report a bug

[Open an issue](https://github.com/ZcashFoundation/zinder/issues/new). Include your network, the steps that cause the problem, and the output of `zinder --version` if you run Zinder. Issues are public, so leave out seed phrases, keys, passwords, and any address you want to keep private.

## Report a problem with a public server

First, open the status page of the server you use:

- **Lightwalletd:** [Mainnet](https://lwd.zfnd.org/status) or [Testnet](https://testnet.lwd.zfnd.org/status)
- **Native API:** [Mainnet](https://wallet.zfnd.org/status) or [Testnet](https://testnet.wallet.zfnd.org/status)

If `status` is `not_ready`, the `cause` field says why. If it stays that way, or if the server is `ready` and your request still fails, [open an issue](https://github.com/ZcashFoundation/zinder/issues/new). Include the server address, the time, the `cause`, and the error your app received.

The [error guide](reference/error-vocabulary.md) explains which errors you can retry.

## Report a security vulnerability

[Report it privately on GitHub](https://github.com/ZcashFoundation/zinder/security/advisories/new). Don't open an issue, because everyone can read it before a fix exists. The [security policy](../SECURITY.md) explains what to include and what happens next.

## Contribute a change

Read the [testing guide](runbooks/testing.md), then [open a pull request](https://github.com/ZcashFoundation/zinder/pulls).
