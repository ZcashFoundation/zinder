//! Wire-level readers that do not share Zinder's generated message types.

use std::collections::{BTreeMap, HashMap};

use eyre::{bail, ensure, eyre};
use prost::{
    Message,
    bytes::{Buf, BufMut},
};
use prost_types::{DescriptorProto, FileDescriptorSet, field_descriptor_proto::Type};
use tonic::{
    Request, Status,
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
    transport::Channel,
};
use zinder_proto::LIGHTWALLETD_COMPAT_FILE_DESCRIPTOR_SET;

const SERVICE_PATH: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer";

/// Passes gRPC message payloads through without decoding them.
#[derive(Clone, Copy, Default)]
struct RawCodec;

struct RawEncoder;
struct RawDecoder;

impl Encoder for RawEncoder {
    type Item = Vec<u8>;
    type Error = Status;

    fn encode(&mut self, message: Vec<u8>, destination: &mut EncodeBuf<'_>) -> Result<(), Status> {
        destination.put_slice(&message);
        Ok(())
    }
}

impl Decoder for RawDecoder {
    type Item = Vec<u8>;
    type Error = Status;

    fn decode(&mut self, source: &mut DecodeBuf<'_>) -> Result<Option<Vec<u8>>, Status> {
        let remaining = source.remaining();
        Ok(Some(source.copy_to_bytes(remaining).to_vec()))
    }
}

impl Codec for RawCodec {
    type Encode = Vec<u8>;
    type Decode = Vec<u8>;
    type Encoder = RawEncoder;
    type Decoder = RawDecoder;

    fn encoder(&mut self) -> RawEncoder {
        RawEncoder
    }

    fn decoder(&mut self) -> RawDecoder {
        RawDecoder
    }
}

/// Calls the server-streaming `method` with already-encoded `request` bytes
/// and returns each response message's payload bytes, as they arrived.
pub(super) async fn raw_server_stream(
    channel: &Channel,
    method: &str,
    request: Vec<u8>,
) -> eyre::Result<Vec<Vec<u8>>> {
    let mut client = tonic::client::Grpc::new(channel.clone());
    client.ready().await?;
    let path = format!("{SERVICE_PATH}/{method}").parse()?;
    let mut stream = client
        .server_streaming(Request::new(request), path, RawCodec)
        .await?
        .into_inner();
    let mut messages = Vec::new();
    while let Some(message) = stream.message().await? {
        messages.push(message);
    }
    Ok(messages)
}

/// Top-level field numbers present in an encoded message, in wire order.
pub(super) fn top_level_field_numbers(mut bytes: &[u8]) -> eyre::Result<Vec<u32>> {
    let mut numbers = Vec::new();
    while !bytes.is_empty() {
        let (number, wire_type) = read_tag(&mut bytes)?;
        skip_field(&mut bytes, wire_type)?;
        numbers.push(number);
    }
    Ok(numbers)
}

/// Message and field definitions read from the vendored lightwallet-protocol
/// descriptor set, which a wallet compiles its own client against.
pub(super) struct ProtocolSchema {
    messages: HashMap<String, DescriptorProto>,
}

impl ProtocolSchema {
    pub(super) fn vendored() -> eyre::Result<Self> {
        let set = FileDescriptorSet::decode(LIGHTWALLETD_COMPAT_FILE_DESCRIPTOR_SET)?;
        let mut messages = HashMap::new();
        for file in set.file {
            let prefix = format!(".{}", file.package());
            for message in file.message_type {
                register(&mut messages, &prefix, message);
            }
        }
        Ok(Self { messages })
    }

    /// Returns the number the descriptor gives `field` of `message`.
    pub(super) fn field_number(&self, message: &str, field: &str) -> eyre::Result<u32> {
        let definition = self.message(message)?;
        let number = definition
            .field
            .iter()
            .find(|candidate| candidate.name() == field)
            .map(prost_types::FieldDescriptorProto::number)
            .ok_or_else(|| eyre!("{message} has no field {field}"))?;
        Ok(u32::try_from(number)?)
    }

    /// Decodes `bytes` as `message` strictly: every field must be declared by
    /// the descriptor with a compatible wire type, and nested messages decode
    /// recursively. Adds one to `tally["Message.field"]` for each field seen.
    pub(super) fn decode_strict(
        &self,
        message: &str,
        bytes: &[u8],
        tally: &mut BTreeMap<String, usize>,
    ) -> eyre::Result<()> {
        let definition = self.message(message)?;
        let mut remaining = bytes;
        while !remaining.is_empty() {
            let (number, wire_type) = read_tag(&mut remaining)?;
            let field = definition
                .field
                .iter()
                .find(|candidate| u32::try_from(candidate.number()).ok() == Some(number))
                .ok_or_else(|| eyre!("{message} carries field {number} its descriptor lacks"))?;
            let field_type = field.r#type();
            ensure!(
                wire_type == wire_type_of(field_type)?,
                "{message}.{} arrived with wire type {wire_type}, expected {}",
                field.name(),
                wire_type_of(field_type)?
            );
            *tally
                .entry(format!("{}.{}", definition.name(), field.name()))
                .or_default() += 1;
            if field_type == Type::Message {
                let payload = read_length_delimited(&mut remaining)?;
                self.decode_strict(field.type_name(), payload, tally)?;
            } else {
                skip_field(&mut remaining, wire_type)?;
            }
        }
        Ok(())
    }

    fn message(&self, name: &str) -> eyre::Result<&DescriptorProto> {
        let qualified = if name.starts_with('.') {
            name.to_owned()
        } else {
            format!(".cash.z.wallet.sdk.rpc.{name}")
        };
        self.messages
            .get(&qualified)
            .ok_or_else(|| eyre!("descriptor set has no message {qualified}"))
    }
}

fn register(
    messages: &mut HashMap<String, DescriptorProto>,
    prefix: &str,
    message: DescriptorProto,
) {
    let name = format!("{prefix}.{}", message.name());
    for nested in message.nested_type.clone() {
        register(messages, &name, nested);
    }
    messages.insert(name, message);
}

fn wire_type_of(field_type: Type) -> eyre::Result<u32> {
    match field_type {
        Type::Int32
        | Type::Int64
        | Type::Uint32
        | Type::Uint64
        | Type::Sint32
        | Type::Sint64
        | Type::Bool
        | Type::Enum => Ok(0),
        Type::Fixed64 | Type::Sfixed64 | Type::Double => Ok(1),
        Type::String | Type::Bytes | Type::Message => Ok(2),
        Type::Fixed32 | Type::Sfixed32 | Type::Float => Ok(5),
        Type::Group => bail!("group fields are not part of the lightwallet protocol"),
    }
}

fn read_varint(bytes: &mut &[u8]) -> eyre::Result<u64> {
    let mut accumulated = 0_u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = bytes
            .split_first()
            .ok_or_else(|| eyre!("varint truncated"))?;
        *bytes = rest;
        ensure!(shift < 63 || byte <= 1, "varint overflows 64 bits");
        accumulated |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(accumulated);
        }
    }
    bail!("varint longer than ten bytes")
}

fn read_tag(bytes: &mut &[u8]) -> eyre::Result<(u32, u32)> {
    let tag = read_varint(bytes)?;
    Ok((u32::try_from(tag >> 3)?, u32::try_from(tag & 0x7)?))
}

fn read_length_delimited<'bytes>(bytes: &mut &'bytes [u8]) -> eyre::Result<&'bytes [u8]> {
    let length = usize::try_from(read_varint(bytes)?)?;
    let (payload, rest) = bytes
        .split_at_checked(length)
        .ok_or_else(|| eyre!("length-delimited field truncated"))?;
    *bytes = rest;
    Ok(payload)
}

fn skip_field(bytes: &mut &[u8], wire_type: u32) -> eyre::Result<()> {
    match wire_type {
        0 => {
            read_varint(bytes)?;
        }
        1 => skip_fixed(bytes, 8)?,
        2 => {
            read_length_delimited(bytes)?;
        }
        5 => skip_fixed(bytes, 4)?,
        other => bail!("unsupported wire type {other}"),
    }
    Ok(())
}

fn skip_fixed(bytes: &mut &[u8], width: usize) -> eyre::Result<()> {
    *bytes = bytes
        .get(width..)
        .ok_or_else(|| eyre!("fixed-width field truncated"))?;
    Ok(())
}

/// Depth of the Sapling, Orchard, and Ironwood note commitment trees.
const TREE_DEPTH: u8 = 32;

/// Number of note commitments in a legacy `z_gettreestate` `finalState`.
///
/// This is the serialization librustzcash reads as a `CommitmentTree`: an
/// optional left leaf, an optional right leaf, and a list of optional parent
/// hashes where parent `i` stands for `2^(i + 1)` completed leaves. The shape
/// must be one a depth-32 tree produces: a right leaf needs a left leaf,
/// parents need a left leaf, and there are at most 31.
pub(super) fn legacy_tree_size(final_state: &[u8]) -> eyre::Result<u64> {
    fn optional_node(bytes: &mut &[u8]) -> eyre::Result<bool> {
        let (&flag, rest) = bytes
            .split_first()
            .ok_or_else(|| eyre!("tree truncated before an optional node"))?;
        *bytes = rest;
        match flag {
            0 => Ok(false),
            1 => {
                *bytes = bytes
                    .get(32..)
                    .ok_or_else(|| eyre!("tree truncated inside a node"))?;
                Ok(true)
            }
            other => bail!("optional node flag {other} is neither 0 nor 1"),
        }
    }

    let mut bytes = final_state;
    let has_left = optional_node(&mut bytes)?;
    let has_right = optional_node(&mut bytes)?;
    ensure!(has_left || !has_right, "a right leaf needs a left leaf");
    let mut size = u64::from(has_left) + u64::from(has_right);
    let (&parent_count, rest) = bytes
        .split_first()
        .ok_or_else(|| eyre!("tree truncated before its parent list"))?;
    ensure!(
        parent_count < TREE_DEPTH,
        "a depth-{TREE_DEPTH} tree has at most {} parents, got {parent_count}",
        TREE_DEPTH - 1
    );
    ensure!(
        parent_count == 0 || has_left,
        "parents exist only beside a left leaf"
    );
    bytes = rest;
    for parent_index in 0..u32::from(parent_count) {
        if optional_node(&mut bytes)? {
            size += 1_u64 << (parent_index + 1);
        }
    }
    ensure!(bytes.is_empty(), "tree has trailing bytes");
    Ok(size)
}

/// Payloads of every length-delimited field `number` at the top level of a
/// message, in wire order.
pub(super) fn length_delimited_fields(mut bytes: &[u8], number: u32) -> eyre::Result<Vec<&[u8]>> {
    let mut payloads = Vec::new();
    while !bytes.is_empty() {
        let (field, wire_type) = read_tag(&mut bytes)?;
        if field == number {
            ensure!(wire_type == 2, "field {number} is not length-delimited");
            payloads.push(read_length_delimited(&mut bytes)?);
        } else {
            skip_field(&mut bytes, wire_type)?;
        }
    }
    Ok(payloads)
}

/// The value of the varint field `number` at the top level of a message, or
/// zero when absent, as proto3 reads it.
pub(super) fn varint_field(mut bytes: &[u8], number: u32) -> eyre::Result<u64> {
    let mut found = 0;
    while !bytes.is_empty() {
        let (field, wire_type) = read_tag(&mut bytes)?;
        if field == number {
            ensure!(wire_type == 0, "field {number} is not a varint");
            found = read_varint(&mut bytes)?;
        } else {
            skip_field(&mut bytes, wire_type)?;
        }
    }
    Ok(found)
}

/// The payload of the one length-delimited field `number` of a message.
pub(super) fn only_field(bytes: &[u8], number: u32) -> eyre::Result<&[u8]> {
    let mut payloads = length_delimited_fields(bytes, number)?;
    match (payloads.pop(), payloads.is_empty()) {
        (Some(payload), true) => Ok(payload),
        _ => bail!("field {number} must appear exactly once"),
    }
}
