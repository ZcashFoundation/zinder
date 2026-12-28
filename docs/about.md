# About Zinder

<!-- description: Zinder is an open-source Zcash indexer from the Zcash Foundation. See what it does, who runs the public servers, and how stable it is. -->

Zinder is an open-source Zcash indexer from the [Zcash Foundation](https://zfnd.org/), a nonprofit that builds privacy software for Zcash. Wallets, payment apps, and block explorers use it to read the chain without each building an index of their own.

## What you can use

You can connect to the Foundation's [public servers](reference/public-endpoints.md) on Mainnet and Testnet for free and without an account. They serve wallets that use lightwalletd and apps that use Zinder's native gRPC API.

You can also [run your own server](runbooks/deploying.md). Zinder reads blocks from a [Zebra](https://github.com/ZcashFoundation/zebra) or [Zakura](https://github.com/zakura-core/zakura) node that you control. Block explorers need their own server, because the public servers don't answer explorer queries.

## What the servers can see

Your keys stay on your device. When you connect directly, a server can see your IP address and any transparent addresses you look up. [Check what each privacy option hides](reference/wallet-privacy.md) before you choose a server.

## How stable it is

Zinder 1.0 is in beta. The lightwalletd and native wallet APIs are part of its [stability promise](architecture/public-interfaces.md). The explorer API is experimental and can change during 1.x. [Read the release notes](https://github.com/ZcashFoundation/zinder/releases) before you upgrade.

## Source and license

The code is on [GitHub](https://github.com/ZcashFoundation/zinder) under the [MIT license](../LICENSE). To ask a question or report a problem, [contact the maintainers](contact.md).
