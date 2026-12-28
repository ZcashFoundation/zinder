# Contact the maintainers

<!-- description: Ask a question, report a bug or a public server problem, or send a private security report to the Zinder maintainers. -->

The Zinder maintainers work on GitHub. Choose the option that matches what you need.

## Ask a question or report a bug

[Open an issue](https://github.com/ZcashFoundation/zinder/issues/new). Include the output of `zinder --version`, your network, and the steps that cause the problem. Issues are public, so leave out seed phrases, keys, passwords, and any address you want to keep private.

## Report a problem with a public server

First, open the server's status page, such as [Mainnet](https://lwd.zfnd.org/status) or [Testnet](https://testnet.lwd.zfnd.org/status). If `status` is `not_ready`, the server is still catching up or has lost its node. If it stays that way, or if `status` is `ready` and your request still fails, [open an issue](https://github.com/ZcashFoundation/zinder/issues/new). Include the server address, the time, and the error your app received.

The [error guide](reference/error-vocabulary.md) explains which errors you can retry.

## Report a security vulnerability

[Report it privately on GitHub](https://github.com/ZcashFoundation/zinder/security/advisories/new). Don't open an issue, because everyone can read it before a fix exists. The [security policy](../SECURITY.md) explains what to include and what happens next.

## Contribute a change

Read the [testing guide](runbooks/testing.md), then [open a pull request](https://github.com/ZcashFoundation/zinder/pulls).
