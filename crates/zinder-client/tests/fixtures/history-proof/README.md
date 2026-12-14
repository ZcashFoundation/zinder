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
