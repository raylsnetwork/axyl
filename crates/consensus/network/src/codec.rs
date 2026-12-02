//! Codec for encoding/decoding consensus network messages.

use crate::{
    admission::{AdmissionClass, RequestPermits},
    PeerExchangeMap,
};
use async_trait::async_trait;
use futures::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use libp2p::{request_response::Codec, StreamProtocol};
use rayls_infrastructure_types::encode_into_buffer;
use serde::{de::DeserializeOwned, Serialize};
use snap::read::FrameDecoder;
use std::{
    fmt,
    io::{Read as _, Write as _},
    marker::PhantomData,
};

#[cfg(test)]
#[path = "tests/codec_tests.rs"]
mod codec_tests;

/// Convenience type for all traits implemented for messages used for RL request-response codec.
pub trait RLMessage:
    Send + Serialize + DeserializeOwned + Clone + fmt::Debug + From<PeerExchangeMap> + 'static
{
    /// Function to intercept peer exchange messages at the network layer before passing to the
    /// application layer. Only the network layer needs peer exchange messages.
    fn peer_exchange_msg(&self) -> Option<PeerExchangeMap>;

    /// The admission class of this message, for a request the network limits per peer.
    ///
    /// Such a request takes a permit in the swarm loop before it is forwarded, and the
    /// application keeps the permit until the work behind the request ends. Requests
    /// without a class are forwarded as they come.
    fn admission_class(&self) -> Option<AdmissionClass> {
        None
    }

    /// The admission class bounding our answer to this request, for an answer the network
    /// limits per peer while it is written.
    ///
    /// Such a request takes this class's permits in the swarm loop, before its
    /// [`admission_class`](Self::admission_class) permits. They go with the answer until libp2p
    /// is done writing it, so a peer that does not read holds them until its request times out.
    fn response_admission_class(&self) -> Option<AdmissionClass> {
        None
    }

    /// The answer to a request refused by admission, for a response type that has one.
    ///
    /// A request whose class is declared but whose response type has no busy answer is
    /// dropped on refusal, which the requester sees as a failed request.
    fn busy() -> Option<Self> {
        None
    }
}

/// A response on its way to or from a peer.
///
/// An answer this node sends carries the permits of its request's answer class
/// ([`RLMessage::response_admission_class`]). libp2p hands it to [`RLCodec`] to write and drops it
/// when the write ends, however it ends, which gives the permits back. A response read from a peer
/// holds none.
#[derive(Debug)]
pub struct HeldResponse<Res> {
    /// The response itself.
    pub(crate) msg: Res,
    /// The answer-class permits, kept until the write ends.
    pub(crate) guard: Option<RequestPermits>,
}

impl<Res> HeldResponse<Res> {
    /// The response, giving back any permits it held.
    pub fn into_inner(self) -> Res {
        self.msg
    }
}

impl<Res> From<Res> for HeldResponse<Res> {
    fn from(msg: Res) -> Self {
        Self { msg, guard: None }
    }
}

/// The Rayls Network request/response codec for consensus messages between peers.
///
/// The codec is stateless apart from the maximum message size. Each read or write allocates
/// temporary buffers for that message only, so memory is released as soon as the call completes
/// or is cancelled. All messages include a 4-byte prefix that indicates the message's
/// uncompressed length. Buffers grow only as data is produced, so a peer that sends only the
/// length prefix reserves no buffer.
#[derive(Clone, Debug)]
pub struct RLCodec<Req, Res> {
    /// The maximum size (bytes) for a single message.
    ///
    /// The 4-byte message prefix does not count towards this value.
    max_chunk_size: usize,
    /// Phantom data for codec that indicates network message type.
    _phantom: PhantomData<(Req, Res)>,
}

impl<Req, Res> RLCodec<Req, Res> {
    pub fn new(max_chunk_size: usize) -> Self {
        // Buffers are allocated per message rather than stored here: libp2p clones the codec
        // for every substream, and a substream exchanges only one request/response, so reuse
        // would be minimal while large buffers would be retained between calls.
        Self { max_chunk_size, _phantom: PhantomData::<(Req, Res)> }
    }

    /// Convenience method to keep READ logic DRY.
    ///
    /// This method is used to read requests and responses from peers.
    #[inline]
    async fn decode_message<T, M>(&mut self, io: &mut T) -> std::io::Result<M>
    where
        T: AsyncRead + Unpin + Send,
        M: RLMessage,
    {
        // Scoped to this message so a large or partially-read message does not pin memory on
        // the codec after the call completes or is cancelled.
        let mut compressed_buffer: Vec<u8> = Vec::new();

        let mut prefix = [0; 4];
        io.read_exact(&mut prefix).await?;

        // NOTE: cast u32 to usize is safe
        let length = u32::from_le_bytes(prefix) as usize;

        if length > self.max_chunk_size {
            return Err(std::io::Error::other("prefix indicates message size is too large"));
        }

        // take max possible compression size based on reported length
        // this is used to limit the amount read in case peer used malicious prefix
        //
        // NOTE: usize -> u64 won't lose precision (even on 32bit system)
        let max_compress_len = snap::raw::max_compress_len(length);
        io.take(max_compress_len as u64).read_to_end(&mut compressed_buffer).await?;

        // The body has arrived, so no `.await` remains between allocating the output buffer and
        // dropping it: the rest of this function is synchronous. Sizing from the prefix here
        // therefore cannot pin memory across the stream timeout or a cancellation. Reject an
        // empty body first so a prefix-only request still allocates nothing.
        if length > 0 && compressed_buffer.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "empty body for non-zero declared length",
            ));
        }

        // Decompress into `decode_buffer`, capping the output at the declared length so snappy
        // amplification can't exceed it. The exact capacity avoids `read_to_end` doubling to
        // ~2x the declared size when the output is a power of two (e.g. the 2 MiB limit).
        let mut decode_buffer = Vec::with_capacity(length);
        let reader = std::io::Cursor::new(&compressed_buffer);
        let snappy_decoder = FrameDecoder::new(reader);
        snappy_decoder.take(length as u64).read_to_end(&mut decode_buffer)?;

        // Decompression is complete and the decoder no longer borrows `compressed_buffer`.
        // Release it before `bcs::from_bytes` allocates the owned message on top of it.
        drop(compressed_buffer);

        // the prefix declares the exact uncompressed length; shorter data is a protocol violation
        if decode_buffer.len() < length {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "decompressed data smaller than declared prefix",
            ));
        }

        bcs::from_bytes(&decode_buffer).map_err(std::io::Error::other)
    }

    /// Convenience method to keep WRITE logic DRY.
    ///
    /// This method is used to write requests and responses from peers.
    #[inline]
    async fn encode_message<T, M>(&mut self, io: &mut T, msg: M) -> std::io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
        M: RLMessage,
    {
        // Build and compress the message before touching the wire. Locals in an async fn stay in
        // the future's state across `.await` points unless dropped, so this keeps `msg` and
        // `encoded` from being pinned while waiting for a slow peer.
        let mut encoded: Vec<u8> = Vec::new();

        encode_into_buffer(&mut encoded, &msg).map_err(|e| {
            let error = format!("encode into buffer: {e}");
            std::io::Error::other(error)
        })?;

        // `msg` is no longer needed. Release it before compression and I/O.
        drop(msg);

        if encoded.len() > self.max_chunk_size {
            return Err(std::io::Error::other("encode data > max_chunk_size"));
        }

        // length prefix for uncompressed bytes
        //
        // NOTE: 32bit max 4,294,967,295
        let prefix = (encoded.len() as u32).to_le_bytes();

        // `encoded` is our own size-checked message, so the maximum compressed size is known.
        // Allocate once to avoid repeated reallocations for large messages.
        let mut compressed_buffer = Vec::with_capacity(snap::raw::max_compress_len(encoded.len()));

        // Scoped so the encoder's mutable borrow of `compressed_buffer` ends before the write.
        {
            let mut encoder = snap::write::FrameEncoder::new(&mut compressed_buffer);
            encoder.write_all(&encoded)?;
            encoder.flush()?;
        }

        // Release the uncompressed buffer before awaiting. Only the prefix and compressed bytes
        // are needed from here on.
        drop(encoded);

        // Do I/O only after compression succeeds, so a compression failure cannot leave a stray
        // length prefix on the stream.
        io.write_all(&prefix).await?;
        io.write_all(&compressed_buffer).await?;

        Ok(())
    }
}

#[async_trait]
impl<Req, Res> Codec for RLCodec<Req, Res>
where
    Req: RLMessage,
    Res: RLMessage,
{
    type Protocol = StreamProtocol;
    type Request = Req;
    type Response = HeldResponse<Res>;

    async fn read_request<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
    ) -> std::io::Result<Self::Request>
    where
        T: AsyncRead + Unpin + Send,
    {
        self.decode_message(io).await
    }

    async fn read_response<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
    ) -> std::io::Result<Self::Response>
    where
        T: AsyncRead + Unpin + Send,
    {
        self.decode_message::<T, Res>(io).await.map(HeldResponse::from)
    }

    async fn write_request<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
        req: Self::Request,
    ) -> std::io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        self.encode_message(io, req).await
    }

    async fn write_response<T>(
        &mut self,
        _: &Self::Protocol,
        io: &mut T,
        res: Self::Response,
    ) -> std::io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        // The guard lives until this write ends, written, failed or dropped with the future.
        let HeldResponse { msg, guard: _guard } = res;
        self.encode_message(io, msg).await
    }
}
