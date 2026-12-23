# Generate bindings from a pinned release

<!-- description: Download and verify the protocol files for your server, generate a client, and check for breaking changes before an upgrade. -->

Use the same Zinder release as your server. Record its tag and your generator versions in your build.

## Download the protocol files

Each release publishes `zinder-api-docs-<tag>.tar.gz` and a signed checksum
manifest. The commands below ask the public Testnet server for its release and
download the matching files. For another server, change the address or set `tag`
yourself. Run them with Bash in an empty directory. You need `grpcurl`, `jq`,
`curl`, `sha256sum`, and [Cosign](https://docs.sigstore.dev/cosign/system_config/installation/).

```bash
tag="v$(grpcurl -d '{}' testnet.wallet.zfnd.org:443 \
  zinder.v1.chain.ChainIndex/ServerInfo | jq -r '.info.common.serviceVersion')"
archive="zinder-api-docs-${tag}.tar.gz"
release="https://github.com/ZcashFoundation/zinder/releases/download/${tag}"
curl -fsSL --remote-name-all "$release/$archive" "$release/SHA256SUMS" \
  "$release/SHA256SUMS.sigstore.json"
cosign verify-blob --bundle SHA256SUMS.sigstore.json \
  --certificate-identity "https://github.com/ZcashFoundation/zinder/.github/workflows/release.yml@refs/tags/${tag}" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  SHA256SUMS &&
  awk -v asset="$archive" '$2 == asset' SHA256SUMS | sha256sum --check --strict
```

After you see `Verified OK` and the archive name followed by `OK`, extract it.

```bash
mkdir contract
tar -xzf "$archive" -C contract
cd contract
```

## Read blocks in Python

Run these steps in the extracted `contract` directory with Python 3.10 or later.

1. Generate the `ChainIndex` and `WalletIndex` clients. Pin the `grpcio-tools`
   version in your own project.

   ```bash
   python3 -m venv .venv
   .venv/bin/pip install grpcio-tools
   mkdir -p gen/grpc-python
   .venv/bin/python -m grpc_tools.protoc -I proto \
     --python_out=gen/grpc-python --grpc_python_out=gen/grpc-python \
     proto/zinder/v1/ops/server_info.proto proto/zinder/v1/chain/chain.proto \
     proto/zinder/v1/wallet/wallet.proto
   ```

2. Save this program as `latest_blocks.py`. It reads the latest block, then the
   last ten blocks from the same snapshot.

   ```python
   import grpc
   from zinder.v1.chain import chain_pb2, chain_pb2_grpc

   SERVER = "testnet.wallet.zfnd.org:443"

   with grpc.secure_channel(SERVER, grpc.ssl_channel_credentials()) as channel:
       chain = chain_pb2_grpc.ChainIndexStub(channel)

       latest = chain.VisibleTipBlock(chain_pb2.VisibleTipBlockRequest(), timeout=10)
       tip = latest.chain_view.chain_epoch.visible_tip
       print("latest block", tip.height, tip.hash)

       request = chain_pb2.CompactBlocksInRangeRequest(
           start_height=tip.height - 9, end_height=tip.height, at_visible_tip=tip
       )
       for chunk in chain.CompactBlocksInRange(request, timeout=30):
           if chunk.HasField("item"):
               block = chunk.item
               print(block.height, block.block_hash, len(block.transactions))
   ```

3. Run it.

   ```bash
   PYTHONPATH=gen/grpc-python .venv/bin/python latest_blocks.py
   ```

   It prints the latest block, then the height, hash, and transaction count of
   ten blocks. The last of the ten matches the latest block.

For address history and deposits, send the requests in
[Look up a transparent address](integration-surfaces.md#look-up-a-transparent-address)
through `wallet_pb2_grpc.WalletIndexStub`.

## Generate clients for other languages

Run Buf from the root of the extracted archive. The included generation
template uses the `protoc` on your `PATH` to generate Python message bindings
for all schemas. Zinder CI uses Buf 1.76.0 and protoc 37.1.

```bash
buf build
buf generate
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

The `openapi/` files in the archive list the methods and message fields for
reference. You can’t call the API with them. The native servers accept gRPC and
gRPC-Web, and they answer a JSON request to one of the listed paths with HTTP 415.

## Check for breaking changes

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
