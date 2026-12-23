# History proofs

These fixtures let the client verify real Mainnet and Testnet commitments without
contacting a server. Each `.bin` is a protobuf `HistoryProofResponse`.
It contains the proof epochs only. The gRPC replay test adds its own
chain view so it can exercise pin expiration independently of the proof.

| File | Committing height | What the test checks |
| --- | ---: | --- |
| `mainnet-canopy.bin` | 1,046,416 | Heartwood and Canopy use separate V1 trees. |
| `mainnet-nu5.bin` | 1,687,120 | The NU5 header closes the Canopy tree and commits to authorizing data. |
| `mainnet-nu63.bin` | 3,428,158 | The NU6.3 activation crosses from V2 to V3 and introduces Ironwood roots. |
| `mainnet-birthday.bin` | 1,687,120 | The same proof binds the last Canopy state at 1,687,103 and the NU5 activation state at 1,687,104. The activation path already links the two epochs. |

The Mainnet proofs were assembled from archived blocks and checked Zinder tree
states. Replay started at Heartwood for the first two upgrades. For NU6.3,
Zebra's V2 leaf at the start of NU6.2 seeded the earlier tree. The history
writer checked the commitment of each successive header. The lean and
full-block layouts produced the same proofs.

The SDK tests pin the expected anchor hashes separately and use the
bundled activation schedule for each network. Preserve those inputs when testing
a new encoder. A self-consistent response alone cannot establish that the
anchor belongs to the chain the wallet intended to use.

## Testnet activation blocks

The inputs are the public block vectors and final Sapling roots from
`zebra-test` 6.0.0. The independent Python encoder builds a V1 leaf from
the activation header, final Sapling root, and zero Sapling transaction count.
It checks that the leaf hash equals the commitment in the next header before
serializing the proof.

| File | First leaf | Committing height |
| --- | ---: | ---: |
| `testnet-heartwood.bin` | 903,800 | 903,801 |
| `testnet-canopy.bin` | 1,028,500 | 1,028,501 |

These are single-leaf proofs. The Canopy case checks the new tree starting
at activation. The Mainnet vectors exercise the links between trees.

## Mainnet shielded scan at Canopy

The two raw blocks come from the `zebra-test` 6.0.0 vectors
`block-main-1-046-400.txt` (hex decoded) and `block-main-1-046-401.bin`.
`mainnet-pre-canopy.json` contains the Sapling frontier at 1,046,399 from
the same archived replay as `mainnet-canopy.bin`. The client checks that
frontier against the predecessor leaf and verifies both original blocks
under the pinned hash at height 1,046,416.

Block 1,046,400 has no shielded transactions. It exercises the activation
root without a transaction witness. The following block has 47 transactions.
Its v4 openings use full preimages. The test checks the reconstructed Merkle
root and rejects a changed preimage.

## Mixed transactions after NU5

The raw blocks at 1,687,106 and 1,687,107 come from the hex-encoded
`block-main-1-687-106.txt` and `block-main-1-687-107.txt` in
`zebra-test` 6.0.0. Block 1,687,105 has no shielded activity, so its
proven starting frontier is identical to `mainnet-nu5-activation.json`.

`mainnet-nu5-scan.bin` uses the NU5 section of `mainnet-nu5.bin` and
the same anchor at 1,687,120. Its two paths prove blocks 1,687,105 and
1,687,107. To reproduce the second path, split the two-leaf sibling
of 1,687,105 using the raw headers, that sibling's first and last roots,
and the individual Sapling and Orchard transaction counts of (4, 0)
and (3, 1). The independent ZIP 221 encoder reproduced the exact archived
parent. For 1,687,107 the first sibling is 1,687,106, the second is
the combined 1,687,104 and 1,687,105 node, and the remaining siblings
come from the path for 1,687,105. The SDK recomputes the counts and
transaction IDs from both blocks.

## Dense witness pages and a v6 Sapling spend

`regtest-dense.dat.zst` replaces heights 4 through 30 of the testkit's
`history-chain.json`. Each decompressed record holds a little-endian
32-bit byte length followed by a raw block. The test reads the records
in height order. The uncompressed SHA-256 is
`c3e20003e3a306f2194b9144108c895673ce366727df356f44210326084c00bb`.

The fixture exercises the production limits without storing large scripts
in Git. Heights 4, 5, and 7 through 24 each include a transparent transaction
with a 1,900,000-byte zero-filled unlocking script. The v4 openings at 4
and 5 exceed the 3.5 MiB response limit together. Later versions send
digests, so the 32 MiB raw read budget cuts the second cold page after 23.

Heights 7 through 18 reuse the shielded coinbase outputs from 7, and
19 through 24 reuse those from 19. Each block keeps its own coinbase
input, expiry height, and branch ID. The rebuilt headers commit to the
new transaction lists and history trees and have solved Regtest Equihash
puzzles. The synthetic inputs and repeated coinbase outputs make these
blocks suitable only for testing the indexer and wallet verifier.

Height 26 includes the second transaction from Testnet block 4,601,108
(`00002c7ecb5c6204ebe5528e1e4d0a99d8dfd360e9303d9075fa32ca1b32aa81`)
byte for byte. Zebra's transaction ID for this v6 Sapling spend is
`5f1982e7418b58e18d6539d3c2c0729e0745081b9f0ca26576ea99197dd21f5b`.
The two transaction IDs from the original capture reproduce the Testnet
header's Merkle root.

## Version 7 transactions after NU8

`mainnet-nu8-scan.bin` proves the leaves of 3,705,057, 3,705,058, and
3,705,059 under Mainnet block 3,705,061. The proof and the note commitment
trees in `mainnet-3705057.json` come from the public Zinder 0.44.0 endpoint
at `https://wallet.zfnd.org`. The client checks both against the pinned hash
of 3,705,061.

The raw blocks at 3,705,058 and 3,705,059 come from the public Blockchair
API. The SDK rebuilds the transaction IDs and the Merkle root of 3,705,059.
Block 3,705,058 has no shielded activity. Block 3,705,059 opens with a
version 7 coinbase that pays its reward to Ironwood.
