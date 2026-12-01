//! Raw `GetBlockRange` frames, kept undecoded so range probes can compare the
//! exact bytes the compatibility reader serves.

use std::marker::PhantomData;

use prost::bytes::{Buf as _, Bytes};
use tonic::{
    Status,
    client::Grpc,
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
    codegen::http::uri::PathAndQuery,
};
use zinder_proto::compat::lightwalletd::{BlockId, BlockRange};
use zinder_runtime::AuthenticatedChannel;

use crate::BenchError;

const GET_BLOCK_RANGE_PATH: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange";

struct RawReplyCodec<Req>(PhantomData<fn(Req)>);

impl<Req> Default for RawReplyCodec<Req> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

struct ProtoRequestEncoder<Req>(PhantomData<fn(Req)>);
struct RawBytesDecoder;

impl<Req: prost::Message> Encoder for ProtoRequestEncoder<Req> {
    type Item = Req;
    type Error = Status;

    fn encode(&mut self, request: Req, buffer: &mut EncodeBuf<'_>) -> Result<(), Status> {
        request
            .encode(buffer)
            .map_err(|err| Status::internal(err.to_string()))
    }
}

impl Decoder for RawBytesDecoder {
    type Item = Bytes;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, Status> {
        Ok(Some(frame.copy_to_bytes(frame.remaining())))
    }
}

impl<Req: prost::Message + Default + Send + Sync + 'static> Codec for RawReplyCodec<Req> {
    type Encode = Req;
    type Decode = Bytes;
    type Encoder = ProtoRequestEncoder<Req>;
    type Decoder = RawBytesDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        ProtoRequestEncoder(PhantomData)
    }

    fn decoder(&mut self) -> Self::Decoder {
        RawBytesDecoder
    }
}

/// Opens a server-streaming `GetBlockRange` and yields each reply frame as raw bytes.
pub(super) async fn open_raw_block_range(
    grpc: &mut Grpc<AuthenticatedChannel>,
    start: u32,
    end: u32,
) -> Result<tonic::Streaming<Bytes>, BenchError> {
    grpc.ready()
        .await
        .map_err(|err| BenchError::canonical_read(err.to_string()))?;
    let response = grpc
        .server_streaming(
            tonic::Request::new(BlockRange {
                start: Some(BlockId {
                    height: u64::from(start),
                    hash: Vec::new(),
                }),
                end: Some(BlockId {
                    height: u64::from(end),
                    hash: Vec::new(),
                }),
                pool_types: Vec::new(),
            }),
            PathAndQuery::from_static(GET_BLOCK_RANGE_PATH),
            RawReplyCodec::<BlockRange>::default(),
        )
        .await
        .map_err(|status| BenchError::canonical_read(status.to_string()))?;
    Ok(response.into_inner())
}
