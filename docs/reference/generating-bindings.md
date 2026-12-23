# Generate bindings from a pinned release

<!-- description: Download and verify the protocol files for your server, generate a client, and check for breaking changes before an upgrade. -->

Use the same Zinder release as your server. Record its tag and your generator versions in your build.

## Download the protocol files

You need `curl`, `sha256sum`, and [Cosign](https://docs.sigstore.dev/cosign/system_config/installation/). Run these steps in one shell, in an empty directory.

1. Set `tag` to your server’s release. If you don’t know it, [ask the server](public-endpoints.md#check-the-servers-release).

   ```bash
   tag=v1.0.0-beta.1
   ```

2. Download the files and their signed checksums.

   ```bash
   archive="zinder-api-docs-$tag.tar.gz"
   release="https://github.com/ZcashFoundation/zinder/releases/download/$tag"
   curl -fsSL --remote-name-all "$release/$archive" "$release/SHA256SUMS" \
     "$release/SHA256SUMS.sigstore.json"
   ```

3. Check the signature. You should see `Verified OK`.

   ```bash
   cosign verify-blob --bundle SHA256SUMS.sigstore.json \
     --certificate-identity "https://github.com/ZcashFoundation/zinder/.github/workflows/release.yml@refs/tags/$tag" \
     --certificate-oidc-issuer https://token.actions.githubusercontent.com \
     SHA256SUMS
   ```

4. Check the archive. You should see its name followed by `OK`.

   ```bash
   sha256sum --check --ignore-missing SHA256SUMS
   ```

5. If both checks passed, extract the files.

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

To look up an address, send the [`WalletIndex` requests](integration-surfaces.md#look-up-a-transparent-address)
through `wallet_pb2_grpc.WalletIndexStub`.

## Generate clients for other languages

Run these commands in the extracted `contract` directory. They read the files in
`proto/`. The `openapi/` files are for reference only: the native servers answer
JSON requests with HTTP 415.

### With Buf

Write a [Buf template](https://buf.build/docs/configuration/v2/buf-gen-yaml/) that
pins the Protobuf and gRPC plugins for your language. If you name it
`client.gen.yaml`, this command generates the native Zinder clients.

```bash
buf generate --template client.gen.yaml --path proto/zinder
```

Leave out `--path proto/zinder` to include the lightwalletd, Darkside, and Zebra
files. Zinder CI uses Buf 1.76.0 and protoc 37.1.

### With protoc

Pass the include paths for the API you call.

| API | Include paths |
| --- | --- |
| Native Zinder | `-I proto` |
| lightwalletd | `-I proto/compat/lightwalletd` |
| Darkside, for wallet tests | `-I proto/compat/darkside -I proto/compat/lightwalletd` |
| Zebra | `-I proto/external/zebra` |

To compile several together, put `-I proto` last.

If you redistribute the lightwalletd, Darkside, or Zebra files, keep the `LICENSE`,
`UPSTREAM.md`, `COMMIT`, and `VERSION` files that come with them.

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
