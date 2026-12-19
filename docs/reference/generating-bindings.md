# Generate bindings from a pinned release

<!-- description: Download and verify the protocol files for your server, generate a client, and check for breaking changes before an upgrade. -->

Use the same Zinder release as your server. Record its tag and your generator versions in your build.
Each release publishes `zinder-api-docs-<tag>.tar.gz`. Download the archive and
its signed checksum manifest in an empty directory. This example uses a
signed-in GitHub CLI, Cosign, and `sha256sum`. Set `tag` to the release you run.

```bash
read -r -p "Zinder release tag: " tag
archive="zinder-api-docs-${tag}.tar.gz"
gh release download "$tag" --repo ZcashFoundation/zinder \
  --pattern "$archive" \
  --pattern SHA256SUMS \
  --pattern SHA256SUMS.sigstore.json
cosign verify-blob --bundle SHA256SUMS.sigstore.json \
  --certificate-identity "https://github.com/ZcashFoundation/zinder/.github/workflows/release.yml@refs/tags/${tag}" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  SHA256SUMS &&
  awk -v asset="$archive" '$2 == asset' SHA256SUMS | sha256sum --check --strict
```

After verification succeeds, extract the archive and run Buf from its root.
The included generation template uses the `protoc` on your `PATH` to generate
Python message bindings for all schemas. Zinder CI uses Buf 1.76.0 and
protoc 37.1.

```bash
mkdir contract
tar -xzf "$archive" -C contract
cd contract
buf build
buf generate
```

For Python, install your project’s pinned `grpcio-tools` in a virtual
environment. Generate the `ChainIndex` and `WalletIndex` clients together.

```bash
mkdir -p gen/grpc-python
python3 -m grpc_tools.protoc -I proto \
  --python_out=gen/grpc-python --grpc_python_out=gen/grpc-python \
  proto/zinder/v1/ops/server_info.proto proto/zinder/v1/chain/chain.proto \
  proto/zinder/v1/wallet/wallet.proto
```

For other languages, pin the Protobuf and gRPC plugins in your own template
and pass it to `buf generate --template`. Use `--path proto/zinder` to limit
generation to native Zinder. With `protoc`, use `-I proto` for native Zinder,
`-I proto/compat/lightwalletd` for lightwalletd, `-I proto/compat/darkside` for
Darkside, and `-I proto/external/zebra` for Zebra. When compiling multiple
schema families together, list the vendored include paths before `-I proto`.

`darkside.proto` is a commit-pinned schema for wallet test drivers. It shares
lightwalletd's `cash.z.wallet.sdk.rpc` package and imports its `service.proto`,
so pass both compatibility include paths when generating Darkside bindings.
Keep `LICENSE`, `UPSTREAM.md`, and `COMMIT` alongside any vendored schemas you
redistribute, plus `VERSION` for lightwalletd and Zebra.

The archive includes `zinder.contract.descriptor.bin` for native and vendored
schemas and `zinder.v1.descriptor.bin` for native-only tooling. For an upgrade,
verify and extract the new tag into a separate directory. From the new
directory, compare the full descriptors.

```bash
buf breaking zinder.contract.descriptor.bin \
  --against ../old-contract/zinder.contract.descriptor.bin --config buf.yaml
```

Regenerate with your pinned tools, review the generated changes and release
notes, and test against the server versions you support. Check `ServerInfo`
capabilities before using newly added native behavior.

## Vendor native protocol files

If you vendor files directly from `crates/zinder-proto/proto/`, preserve the `zinder/v1/...` layout and include the imports for each service.

| If you call | Vendor |
| --- | --- |
| `ChainIndex` | `zinder/v1/chain/chain.proto`, `zinder/v1/ops/server_info.proto` |
| `WalletIndex` | the chain set, plus `zinder/v1/wallet/wallet.proto` |
| `ExplorerQuery` | the wallet set, plus `zinder/v1/explorer/explorer.proto` |
| any service | `zinder/v1/ops/error.proto`, which defines the `ErrorReason` names that `ErrorInfo` carries |

1. Record the Zinder commit you copied from in a `COMMIT` file next to the protos.
2. Generate stubs with your own toolchain. Do not edit the vendored files.
3. Add a CI check that fetches each file at the pinned commit and diffs it against your copy, so local edits and upstream changes both fail loudly.
