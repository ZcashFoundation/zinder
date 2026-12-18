<a id="what-does-a-wallet-server-see"></a>

# Wallet privacy with PIR and OHTTP

<!-- description: PIR hides which address you look up. OHTTP hides your IP address from the wallet server. See what each service can still learn. -->

Your wallet finds shielded payments on your device, so your keys and shielded balance stay there. What you reveal while syncing depends on how your wallet asks for data.

| How you check for a payment | What the service sees |
| --- | --- |
| Download blocks directly and scan them locally | The server sees your IP address and the block ranges you request. You send no address. |
| Look up a transparent address directly | The server sees your IP address and the address you ask about. A `light-wallet` server forwards the lookup to its node. |
| Use private information retrieval (PIR) | The lookup service can see a direct connection’s IP address, but the requested record stays private. |
| Sync through Oblivious HTTP (OHTTP) | The relay sees your IP address. The gateway sees the request, including any address in it. |

**Changing your [wallet server address](public-endpoints.md#hosts) alone leaves both PIR and OHTTP off.** Each needs support in your wallet and a separate service.

<a id="hide-which-record-you-look-up"></a>
<a id="hide-a-lookup-with-pir"></a>

## Private lookups with PIR

Suppose you’re checking a transparent deposit. Your wallet can ask a PIR service for the address history without identifying the address to that service.

If a recent payment is missing, [check how far the PIR service has synced](../runbooks/private-wallet-lookup.md) before trying a direct lookup. Switching to a direct lookup can reveal the address or transaction ID.

<a id="hide-your-ip-address-from-the-wallet-server"></a>
<a id="use-ohttp-for-wallet-sync"></a>

## Sync with OHTTP

Your wallet encrypts its request for a gateway and sends it through a relay. The wallet server sees the gateway’s connection. If the relay and gateway share records, their operators may be able to link your IP address to your request.

The [OHTTP gateway](../runbooks/oblivious-http-gateway.md) handles wallet sync. A wallet that also uses PIR connects to the lookup service separately. [Tor](../runbooks/tor-onion-service.md#privacy-boundary-matrix) offers another way to hide your IP address from a destination.

## Can I check what the server sends back?

Yes. With an independent checkpoint and a native Zinder server that supplies proofs, a wallet can [verify a shielded scan](verified-scans.md). This checks the data in the reply. It doesn’t change what the server learns from the request.
