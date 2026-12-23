# Version 7 transaction opening

`v7-all-pools.dat` is a synthetic version 7 transaction with transparent,
Sapling, Orchard, and Ironwood bundles. Its transparent bundle and branch ID
come from the second transaction of the testkit's NU8 Regtest block 127. The
shielded fields are counting bytes, so no proof or signature is valid.

`v7-all-pools-opening.bin` is the opening that `zinder-source` produces for
it. The `compact_openings` tests in `zinder-source` build the same transaction
and pin its ID and the digest of its opening. The tests here pin the same
digest, rebuild the transaction ID from the opening, and compare the result
with `zcash_primitives`.
