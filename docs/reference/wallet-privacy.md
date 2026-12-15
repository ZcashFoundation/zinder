<a id="what-does-a-wallet-server-see"></a>

# Wallet privacy with PIR and OHTTP

<!-- description: PIR hides which address you look up. OHTTP hides your IP address from the wallet server. See what each service can still learn. -->

Your wallet scans blocks on your device, keeping your keys and shielded balance private. When you connect directly, the wallet server sees your IP address, the blocks you request, and any transparent addresses you look up.

Check which privacy services your wallet supports. Entering a [public server address](public-endpoints.md#hosts) alone enables neither PIR nor OHTTP.

<a id="hide-which-record-you-look-up"></a>
<a id="hide-a-lookup-with-pir"></a>

## Private lookups with PIR

**Private information retrieval (PIR)** lets the lookup service answer your request without learning which transparent address you chose. The service still sees your IP address if you connect directly.

If a payment is missing, [check how far the PIR service has synced](../runbooks/private-wallet-lookup.md) before retrying. A lookup without PIR can reveal the address or transaction ID.

The `zinder pir check` command compares coverage in v0.41.0 and is unavailable in v0.40.1.

<a id="hide-your-ip-address-from-the-wallet-server"></a>
<a id="use-ohttp-for-wallet-sync"></a>

## Sync with OHTTP

**Oblivious HTTP (OHTTP)** hides your IP address from the wallet server. The relay sees your IP address but can’t read the encrypted request. The gateway decrypts it and sees any address you query. Operators who share records may be able to link the two.

Check the PIR connection separately because the [sync gateway](../runbooks/oblivious-http-gateway.md) doesn’t route PIR requests. [Tor](../runbooks/tor-onion-service.md#privacy-boundary-matrix) can also hide your IP address from the destination.

Before offering OHTTP to wallets, [test your public route](../runbooks/oblivious-http-gateway.md#qualify-a-route). The v0.40.1 Testnet check used a simulated relay.
