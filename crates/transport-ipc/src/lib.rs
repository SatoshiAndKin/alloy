#![doc = include_str!("../README.md")]
#![doc(
    html_logo_url = "https://raw.githubusercontent.com/alloy-rs/core/main/assets/alloy.jpg",
    html_favicon_url = "https://raw.githubusercontent.com/alloy-rs/core/main/assets/favicon.ico"
)]
#![cfg_attr(not(test), warn(unused_crate_dependencies))]
#![cfg_attr(docsrs, feature(doc_cfg))]

#[macro_use]
extern crate tracing;

use alloy_transport::TransportErrorKind;
use bytes::{Buf, BytesMut};
use futures::{ready, StreamExt};
use interprocess::local_socket::{tokio::prelude::*, Name};
use std::task::Poll::Ready;
use tokio::{
    io::{AsyncRead, AsyncWriteExt},
    select,
};
use tokio_util::io::poll_read_buf;

mod connect;
pub use connect::IpcConnect;

#[cfg(feature = "mock")]
pub mod mock;
#[cfg(feature = "mock")]
pub use mock::MockIpcServer;

type Result<T> = std::result::Result<T, std::io::Error>;

/// An IPC backend task.
struct IpcBackend {
    pub(crate) stream: LocalSocketStream,

    pub(crate) interface: alloy_pubsub::ConnectionInterface,
}

impl IpcBackend {
    /// Connect to a local socket. Either a unix socket or a windows named pipe.
    async fn connect(name: Name<'_>) -> Result<alloy_pubsub::ConnectionHandle> {
        let stream = LocalSocketStream::connect(name).await?;
        let (handle, interface) = alloy_pubsub::ConnectionHandle::new();
        let backend = Self { stream, interface };
        backend.spawn();
        Ok(handle)
    }

    fn spawn(mut self) {
        let fut = async move {
            let (read, mut writer) = self.stream.split();
            let mut read = ReadJsonStream::new(read).fuse();

            let to_frontend = self.interface.frontend_sender();
            // Keep one ordered writer while the reader drains peer responses.
            let writes = async {
                while let Some(msg) = self.interface.recv_from_frontend().await {
                    if let Err(err) = writer.write_all(msg.get().as_bytes()).await {
                        error!(%err, "Failed to write to IPC socket");
                        return Some(TransportErrorKind::custom(err));
                    }
                }
                debug!("Frontend has gone away");
                None
            };
            let reads = async {
                while let Some(item) = read.next().await {
                    match item {
                        Ok(item) => {
                            if to_frontend.send(item).is_err() {
                                debug!("Frontend has gone away");
                                return None;
                            }
                        }
                        Err(err) => return Some(TransportErrorKind::custom(err)),
                    }
                }
                debug!("IPC read stream ended");
                Some(TransportErrorKind::backend_gone())
            };
            // First completion cancels the other direction, including a blocked write.
            let err = select! {
                _ = to_frontend.closed() => None,
                err = reads => err,
                err = writes => err,
            };
            if let Some(err) = err {
                self.interface.close_with_transport_error(err);
            }
        };

        tokio::spawn(fut);
    }
}

/// Default capacity for the IPC buffer.
const CAPACITY: usize = 4096;

/// A stream of JSON-RPC items, read from an [`AsyncRead`] stream.
///
/// Yields an [`std::io::Error`] for invalid JSON, an incomplete value at EOF, or a
/// read failure, then terminates. JSON errors retain the [`alloy_json_rpc::codec::Error`] as
/// their inner error; incomplete values have [`std::io::ErrorKind::UnexpectedEof`]
/// and other JSON failures have [`std::io::ErrorKind::InvalidData`].
/// Clean EOF, including trailing whitespace, terminates without an error.
///
/// Each item is a result; consumers can use [`futures::TryStreamExt`] to
/// collect decoded values while propagating failures:
///
/// ```
/// use alloy_transport_ipc::ReadJsonStream;
/// use futures::TryStreamExt;
///
/// # async fn example() -> std::io::Result<()> {
/// let input = br#"{"value":1}{"value":2}"#.as_slice();
/// let values = ReadJsonStream::<_, alloy_json_rpc::codec::Value>::from(input)
///     .try_collect::<Vec<_>>()
///     .await?;
/// assert_eq!(values.len(), 2);
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
#[pin_project::pin_project]
pub struct ReadJsonStream<T, Item = alloy_json_rpc::PubSubItem> {
    /// The underlying reader.
    #[pin]
    reader: T,
    /// A buffer for reading data from the reader.
    buf: BytesMut,
    /// Incremental object/array framer. Survives across polls so a large
    /// response is scanned once, not re-parsed from byte zero on every read.
    scanner: FrameScanner,
    /// `true` while the current value is incomplete. Small frames that
    /// arrive in one read take the decoder fast path; a partial parse
    /// flips this so subsequent polls skip the wasted probe and only scan.
    partial: bool,
    /// Whether EOF or a terminal error has been observed.
    finished: bool,

    /// PhantomData marking the item type this stream will yield.
    _pd: std::marker::PhantomData<Item>,
}

impl<T: AsyncRead, U> ReadJsonStream<T, U> {
    fn new(reader: T) -> Self {
        Self {
            reader,
            buf: BytesMut::with_capacity(CAPACITY),
            scanner: FrameScanner::default(),
            partial: false,
            finished: false,
            _pd: core::marker::PhantomData,
        }
    }

    /// Total bytes the framer has inspected. Test-only complexity probe.
    #[cfg(test)]
    const fn bytes_examined(&self) -> usize {
        self.scanner.examined
    }
}

impl<T: AsyncRead, U> From<T> for ReadJsonStream<T, U> {
    fn from(reader: T) -> Self {
        Self::new(reader)
    }
}

impl<T: AsyncRead, Item> futures::stream::Stream for ReadJsonStream<T, Item>
where
    Item: serde::de::DeserializeOwned,
{
    type Item = Result<Item>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let mut this = self.project();
        if *this.finished {
            return Ready(None);
        }

        loop {
            // Decode a complete frame from the available bytes.
            // A partial value flips `partial` so we do not re-parse the
            // growing buffer on every subsequent read.
            if !*this.partial && !this.buf.is_empty() {
                match alloy_json_rpc::codec::decode_prefix(this.buf.as_ref()) {
                    Some(Ok((item, end))) => {
                        this.buf.advance(end);
                        // The framer indexes into `buf`, so any advance resets it.
                        this.scanner.reset();
                        return Ready(Some(Ok(item)));
                    }
                    // Incomplete, or complete but not an `Item`. Either way hand
                    // the buffer to the framer instead of re-parsing it.
                    Some(Err(err)) if err.is_eof() || err.is_data() => *this.partial = true,
                    // A number cut off by the end of the buffer, e.g. after `0.`, is
                    // a syntax error rather than EOF. Probe a small buffer again once
                    // more data arrived, so invalid input fails before its frame
                    // closes. Larger ones go to the framer, to keep the cost linear.
                    Some(Err(err)) if error_at_end(&err, this.buf.as_ref()) => {
                        *this.partial = this.buf.len() > CAPACITY;
                    }
                    Some(Err(err)) => {
                        log_invalid_json(&err, this.buf.as_ref());
                        *this.finished = true;
                        return Ready(Some(Err(json_error(err))));
                    }
                    None => {}
                }
            }

            match this.scanner.scan(this.buf.as_ref()) {
                Scan::Frame(end) => {
                    debug!(buf_len = this.buf.len(), end, "Framed IPC JSON value");
                    let frame = &this.buf[..end];
                    match alloy_json_rpc::codec::from_slice::<Item>(frame) {
                        Ok(item) => {
                            this.buf.advance(end);
                            this.scanner.reset();
                            *this.partial = false;
                            return Ready(Some(Ok(item)));
                        }
                        Err(err) => {
                            log_invalid_json(&err, frame);
                            *this.finished = true;
                            return Ready(Some(Err(json_error(err))));
                        }
                    }
                }
                Scan::Incomplete => {
                    // Reserve before reading so `poll_read_buf` always gets a
                    // full page to fill, not whatever slack is left over.
                    this.buf.reserve(CAPACITY);
                    match ready!(poll_read_buf(this.reader.as_mut(), cx, this.buf)) {
                        Ok(0) => {
                            *this.finished = true;
                            if this.scanner.depth != 0 {
                                let err = alloy_json_rpc::codec::decode_prefix::<Item>(this.buf)
                                    .and_then(std::result::Result::err)
                                    .expect("incomplete JSON frame has a parser error");
                                log_invalid_json(&err, this.buf.as_ref());
                                return Ready(Some(Err(json_error(err))));
                            }
                            debug!("IPC socket EOF, stream is closed");
                            return Ready(None);
                        }
                        Ok(data_len) => {
                            debug!(%data_len, "Read data from IPC socket");
                        }
                        Err(err) => {
                            error!(%err, "Failed to read from IPC socket, shutting down");
                            *this.finished = true;
                            return Ready(Some(Err(err)));
                        }
                    }
                }
                Scan::InvalidStart => {
                    error!("IPC stream contained a non-object, non-array JSON value");
                    trace!(
                        buffer = %String::from_utf8_lossy(this.buf.as_ref()),
                        "IPC stream contained a non-object, non-array JSON value. NOTE: Buffer contents do not include invalid utf8.",
                    );
                    *this.finished = true;
                    let err =
                        alloy_json_rpc::codec::from_slice::<Item>(this.buf).err().map_or_else(
                            || {
                                std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    "expected a JSON object or array",
                                )
                            },
                            json_error,
                        );
                    return Ready(Some(Err(err)));
                }
            }
        }
    }
}

/// Returns `true` if the JSON decoder detected `err` at the last byte of `buf`, as it does for a
/// number cut off by the end of the buffer.
fn error_at_end(err: &alloy_json_rpc::codec::Error, buf: &[u8]) -> bool {
    alloy_json_rpc::codec::error_at_end(err, buf)
}

/// Convert a JSON error without discarding its details or EOF classification.
fn json_error(err: alloy_json_rpc::codec::Error) -> std::io::Error {
    let kind = if err.is_eof() {
        std::io::ErrorKind::UnexpectedEof
    } else {
        std::io::ErrorKind::InvalidData
    };
    std::io::Error::new(kind, err)
}

/// Outcome of a [`FrameScanner::scan`] pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scan {
    /// A complete top-level value ends at this exclusive offset.
    Frame(usize),
    /// The buffer ends before the value does.
    Incomplete,
    /// The first non-whitespace byte is neither `{` nor `[`.
    InvalidStart,
}

/// Resumable search for the end of the next top-level JSON value.
///
/// Persisting `pos` across polls is what makes framing O(n) in the frame size:
/// bytes are examined exactly once no matter how the socket chunks them.
#[derive(Clone, Debug, Default)]
struct FrameScanner {
    /// Next byte to inspect. An index into the current buffer.
    pos: usize,
    /// Nesting depth of `{` / `[`. Zero means we have not started a value, or
    /// we just finished one.
    depth: usize,
    /// True while inside a JSON string.
    in_string: bool,
    /// True when the previous in-string byte was an unconsumed `\`.
    escaped: bool,
    /// Total bytes inspected across all [`Self::scan`] calls. Locks the O(n)
    /// guarantee in tests; not compiled into release builds.
    #[cfg(test)]
    examined: usize,
}

impl FrameScanner {
    /// Reset framing state after a complete value is consumed from the buffer.
    ///
    /// `examined` is left intact so tests can sum work across many frames.
    const fn reset(&mut self) {
        self.pos = 0;
        self.depth = 0;
        self.in_string = false;
        self.escaped = false;
    }

    /// Find the exclusive end offset of the next top-level JSON object or array.
    ///
    /// Bytes already inspected are not re-examined on the next call, so a value
    /// split across reads still costs one pass over its bytes in total.
    fn scan(&mut self, buf: &[u8]) -> Scan {
        #[cfg(test)]
        let start = self.pos;
        let scan = self.scan_from(buf);
        #[cfg(test)]
        {
            self.examined += self.pos - start;
        }
        scan
    }

    fn scan_from(&mut self, buf: &[u8]) -> Scan {
        while self.pos < buf.len() {
            if self.in_string {
                if !self.skip_string(buf) {
                    return Scan::Incomplete;
                }
                continue;
            }

            if self.depth == 0 {
                match buf[self.pos] {
                    b' ' | b'\t' | b'\n' | b'\r' => {
                        self.pos += 1;
                    }
                    b'{' | b'[' => {
                        self.depth += 1;
                        self.pos += 1;
                    }
                    _ => {
                        self.pos += 1;
                        return Scan::InvalidStart;
                    }
                }
                continue;
            }

            // Inside a value: SIMD-skip to the next structural byte.
            let Some(rel) = next_structural(&buf[self.pos..]) else {
                self.pos = buf.len();
                return Scan::Incomplete;
            };
            self.pos += rel;
            match buf[self.pos] {
                b'"' => {
                    self.in_string = true;
                    self.pos += 1;
                }
                b'{' | b'[' => {
                    self.depth += 1;
                    self.pos += 1;
                }
                b'}' | b']' => {
                    self.depth -= 1;
                    self.pos += 1;
                    if self.depth == 0 {
                        return Scan::Frame(self.pos);
                    }
                }
                _ => unreachable!("next_structural only yields {{}}[]\""),
            }
        }
        Scan::Incomplete
    }

    /// Advance past the current JSON string. Returns `false` when `buf` ends
    /// before the closing quote (including a trailing unconsumed `\` — that
    /// sets [`Self::escaped`] so the next call resumes correctly).
    fn skip_string(&mut self, buf: &[u8]) -> bool {
        if self.escaped {
            if self.pos >= buf.len() {
                return false;
            }
            self.escaped = false;
            self.pos += 1;
        }

        while self.pos < buf.len() {
            let Some(rel) = memchr::memchr2(b'"', b'\\', &buf[self.pos..]) else {
                self.pos = buf.len();
                return false;
            };
            let idx = self.pos + rel;
            if buf[idx] != b'\\' {
                self.pos = idx + 1;
                self.in_string = false;
                return true;
            }
            // Skip the escaped byte too, deferring if it has not arrived yet.
            if idx + 1 >= buf.len() {
                self.pos = buf.len();
                self.escaped = true;
                return false;
            }
            self.pos = idx + 2;
        }
        false
    }
}

/// Offset of the next `{`, `}`, `[`, `]`, or `"` in `hay`, or `None`.
///
/// `memchr` takes at most three needles, so this scans for the openers and the
/// quote first, then for a closer within whatever prefix that left.
fn next_structural(hay: &[u8]) -> Option<usize> {
    match memchr::memchr3(b'"', b'{', b'[', hay) {
        Some(open) => memchr::memchr2(b'}', b']', &hay[..open]).or(Some(open)),
        None => memchr::memchr2(b'}', b']', hay),
    }
}

/// Log a payload that failed to deserialize, before ending the stream.
fn log_invalid_json(err: &alloy_json_rpc::codec::Error, buf: &[u8]) {
    error!(%err, "IPC response contained invalid JSON. Buffer contents will be logged at trace level");
    trace!(
        buffer = %String::from_utf8_lossy(buf),
        "IPC response contained invalid JSON. NOTE: Buffer contents do not include invalid utf8.",
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_json_rpc::{codec::RawValue, PubSubItem, ResponsePayload};
    use std::future::poll_fn;

    /// The server writes the first response before it drains the second request.
    /// Both messages exceed the socket buffers, so progress requires full duplex IO.
    #[cfg(unix)]
    #[tokio::test]
    async fn reads_response_while_request_write_is_blocked() {
        use alloy_json_rpc::Request;
        use alloy_pubsub::PubSubConnect;
        use std::time::Duration;
        use tokio::{io::AsyncReadExt, sync::oneshot, task::JoinSet, time::timeout};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("duplex.ipc");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let (first_read_tx, first_read_rx) = oneshot::channel();
        let (drain_tx, drain_rx) = oneshot::channel();
        let large_params = "a".repeat(4 * 1024 * 1024);
        let second = Request::new("second", 2.into(), [large_params]).serialize().unwrap();
        let second_bytes = second.serialized().get().as_bytes().to_vec();
        let result = "b".repeat(4 * 1024 * 1024);
        let response = serde_json::to_vec(&serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "result": result,
        }))
        .unwrap();

        // JoinSet aborts the server on a failed assertion or timeout.
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (mut reader, mut writer) = stream.into_split();
            let first =
                ReadJsonStream::<_, Box<RawValue>>::new(&mut reader).next().await.unwrap().unwrap();
            assert!(first.get().contains("first"));
            first_read_tx.send(()).unwrap();
            let mut prefix = [0];
            reader.read_exact(&mut prefix).await.unwrap();
            assert_eq!(prefix[0], second_bytes[0]);
            writer.write_all(&response).await.unwrap();
            drain_rx.await.unwrap();
            let mut rest = vec![0; second_bytes.len() - 1];
            reader.read_exact(&mut rest).await.unwrap();
            assert_eq!(rest, second_bytes[1..]);
            writer.write_all(br#"{"jsonrpc":"2.0","id":2,"result":"0x2"}"#).await.unwrap();
        });

        let frontend = IpcConnect::new(path).into_service().await.unwrap();
        let first = Request::new("first", 1.into(), ()).serialize().unwrap();
        let exchange = async {
            let first = frontend.send(first);
            tokio::pin!(first);
            // Poll the first call until the server confirms receipt.
            select! {
                response = &mut first => panic!("response arrived before the server wrote: {response:?}"),
                received = first_read_rx => received.unwrap(),
            }
            let second = frontend.send(second);
            tokio::pin!(second);
            let first = select! {
                response = &mut first => response.unwrap(),
                response = &mut second => panic!("second response arrived first: {response:?}"),
            };
            assert_eq!(first.id, 1.into());
            let ResponsePayload::Success(raw) = first.payload else { panic!("expected success") };
            assert_eq!(serde_json::from_str::<String>(raw.get()).unwrap(), result);
            drain_tx.send(()).unwrap();
            let second = second.await.unwrap();
            assert_eq!(second.id, 2.into());
            let ResponsePayload::Success(raw) = second.payload else { panic!("expected success") };
            assert_eq!(raw.get(), "\"0x2\"");
            tasks.join_next().await.unwrap().unwrap();
        };
        timeout(Duration::from_secs(5), exchange)
            .await
            .expect("blocked request write must not prevent response reads");
    }

    /// An incomplete response must not hold up the next request on the same socket.
    #[cfg(unix)]
    #[tokio::test]
    async fn writes_request_while_response_is_incomplete() {
        use alloy_json_rpc::Request;
        use alloy_pubsub::PubSubConnect;
        use std::time::Duration;
        use tokio::{sync::oneshot, task::JoinSet, time::timeout};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("partial-response.ipc");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let (partial_tx, partial_rx) = oneshot::channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (reader, mut writer) = stream.into_split();
            let mut requests = ReadJsonStream::<_, Box<RawValue>>::new(reader);
            let first = requests.next().await.unwrap().unwrap();
            assert!(first.get().contains("first"));
            writer.write_all(br#"{"jsonrpc":"2.0","id":1,"result":"0x"#).await.unwrap();
            partial_tx.send(()).unwrap();
            // Do not finish the response until the next request arrives.
            let second = requests.next().await.unwrap().unwrap();
            assert!(second.get().contains("second"));
            writer.write_all(br#"1"}{"jsonrpc":"2.0","id":2,"result":"0x2"}"#).await.unwrap();
        });
        let frontend = IpcConnect::new(path).into_service().await.unwrap();
        let first = Request::new("first", 1.into(), ()).serialize().unwrap();
        let second = Request::new("second", 2.into(), ()).serialize().unwrap();
        let exchange = async {
            let first = frontend.send(first);
            tokio::pin!(first);
            select! {
                response = &mut first => panic!("response was incomplete: {response:?}"),
                sent = partial_rx => sent.unwrap(),
            }
            let (first, second) = tokio::join!(first, frontend.send(second));
            for (response, id) in [(first.unwrap(), 1), (second.unwrap(), 2)] {
                assert_eq!(response.id, id.into());
                let ResponsePayload::Success(raw) = response.payload else {
                    panic!("expected success")
                };
                assert_eq!(raw.get(), format!("\"0x{id}\""));
            }
            tasks.join_next().await.unwrap().unwrap();
        };
        timeout(Duration::from_secs(5), exchange)
            .await
            .expect("partial response must not block writes");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_frontend_cancels_blocked_write() {
        use alloy_json_rpc::Request;
        use alloy_pubsub::PubSubConnect;
        use std::time::Duration;
        use tokio::{io::AsyncReadExt, sync::oneshot, task::JoinSet, time::timeout};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shutdown.ipc");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let (started_tx, started_rx) = oneshot::channel();
        let (drain_tx, drain_rx) = oneshot::channel();
        let request =
            Request::new("large", 1.into(), ["a".repeat(4 * 1024 * 1024)]).serialize().unwrap();
        let request_len = request.serialized().get().len();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prefix = [0];
            stream.read_exact(&mut prefix).await.unwrap();
            started_tx.send(()).unwrap();
            drain_rx.await.unwrap();
            let mut rest = Vec::new();
            stream.read_to_end(&mut rest).await.unwrap();
            assert!(rest.len() < request_len - 1, "shutdown must cancel the pending write");
        });

        let frontend = IpcConnect::new(path).into_service().await.unwrap();
        let exchange = async {
            {
                let call = frontend.send(request);
                tokio::pin!(call);
                select! {
                    response = &mut call => panic!("server sent no response: {response:?}"),
                    started = started_rx => started.unwrap(),
                }
            }
            drop(frontend);
            drain_tx.send(()).unwrap();
            tasks.join_next().await.unwrap().unwrap();
        };
        timeout(Duration::from_secs(5), exchange)
            .await
            .expect("frontend shutdown must close a blocked IPC socket");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn read_failure_cancels_blocked_write() {
        use alloy_json_rpc::Request;
        use alloy_pubsub::{ConnectionHandle, PubSubConnect};
        use alloy_transport::{TransportErrorKind, TransportResult};
        use std::{
            path::PathBuf,
            sync::{
                atomic::{AtomicUsize, Ordering},
                Arc,
            },
            time::Duration,
        };
        use tokio::{io::AsyncReadExt, sync::oneshot, task::JoinSet, time::timeout};

        struct NoReconnect(IpcConnect<PathBuf>, Arc<AtomicUsize>);
        impl PubSubConnect for NoReconnect {
            fn is_local(&self) -> bool {
                true
            }
            async fn connect(&self) -> TransportResult<ConnectionHandle> {
                self.0.connect().await
            }
            async fn try_reconnect(&self) -> TransportResult<ConnectionHandle> {
                self.1.fetch_add(1, Ordering::Relaxed);
                Err(TransportErrorKind::non_retryable_str("test reconnect stopped"))
            }
        }

        // Keep the server's reader open. Only EOF or invalid JSON on its write
        // half can release the client; a failed client write cannot mask the bug.
        for invalid_json in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("read-error.ipc");
            let listener = tokio::net::UnixListener::bind(&path).unwrap();
            let (stop_tx, stop_rx) = oneshot::channel();
            let mut tasks = JoinSet::new();
            tasks.spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let (mut reader, mut writer) = stream.into_split();
                let mut prefix = [0];
                reader.read_exact(&mut prefix).await.unwrap();
                if invalid_json {
                    writer.write_all(b"invalid").await.unwrap();
                } else {
                    writer.shutdown().await.unwrap();
                }
                stop_rx.await.unwrap();
                drop(reader);
            });
            let reconnects = Arc::new(AtomicUsize::new(0));
            let frontend = NoReconnect(IpcConnect::new(path), reconnects.clone())
                .into_service()
                .await
                .unwrap();
            let request =
                Request::new("large", 1.into(), ["a".repeat(4 * 1024 * 1024)]).serialize().unwrap();
            let error = timeout(Duration::from_secs(5), frontend.send(request))
                .await
                .expect("read failure must cancel a pending IPC write")
                .unwrap_err();
            assert!(error.as_transport_err().unwrap().is_non_retryable());
            assert!(error.to_string().contains("test reconnect stopped"));
            assert_eq!(reconnects.load(Ordering::Relaxed), 1);
            stop_tx.send(()).unwrap();
            tasks.join_next().await.unwrap().unwrap();
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn native_batch_and_single_reply_independently_on_the_same_stream() {
        use alloy_json_rpc::Request;
        use alloy_pubsub::PubSubConnect;
        use std::time::Duration;
        use tokio::{sync::oneshot, task::JoinSet, time::timeout};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("batch.ipc");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let (batch_read_tx, batch_read_rx) = oneshot::channel();
        let (reply_batch_tx, reply_batch_rx) = oneshot::channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (reader, mut writer) = stream.into_split();
            let mut reader = ReadJsonStream::<_, serde_json::Value>::new(reader);
            let batch = reader.next().await.unwrap().unwrap();
            let batch = batch.as_array().expect("one native array");
            assert_eq!(batch.len(), 2);
            assert_eq!(batch[0]["id"], 1);
            assert_eq!(batch[1]["id"], 2);
            batch_read_tx.send(()).unwrap();

            let single = reader.next().await.unwrap().unwrap();
            assert_eq!(single["id"], 3);
            writer.write_all(br#"{"jsonrpc":"2.0","id":3,"result":"single"}"#).await.unwrap();

            // An independent single response must arrive before this batch.
            reply_batch_rx.await.unwrap();
            writer.write_all(br#"[{"jsonrpc":"2.0","id":2,"result":"second"},"#).await.unwrap();
            writer.write_all(br#"{"jsonrpc":"2.0","id":1,"result":"first"}]"#).await.unwrap();

            let malformed = reader.next().await.unwrap().unwrap();
            assert_eq!(malformed.as_array().unwrap().len(), 2);
            writer
                .write_all(br#"[{"jsonrpc":"2.0","id":4,"result":"only member"}]"#)
                .await
                .unwrap();

            let next = reader.next().await.unwrap().unwrap();
            assert_eq!(next["id"], 6);
            writer
                .write_all(br#"{"jsonrpc":"2.0","id":6,"result":"still connected"}"#)
                .await
                .unwrap();
        });

        let frontend = IpcConnect::new(path).with_wire_batches(true).into_service().await.unwrap();
        let make_request = |id: u64| Request::new("eth_call", id.into(), ()).serialize().unwrap();
        timeout(Duration::from_secs(5), async {
            let reserved = Request::new("eth_call", "unsubscribe-reserved".to_owned().into(), ())
                .serialize()
                .unwrap();
            let error = frontend.send_wire_batch(vec![reserved]).await.unwrap_err();
            assert!(error.to_string().contains("invalid or duplicate native batch request ID"));
            let (observed_tx, observed_rx) = oneshot::channel();
            let batch = frontend.send_wire_batch_observed(
                vec![make_request(1), make_request(2)],
                move |queue, dispatch| observed_tx.send((queue, dispatch)).unwrap(),
            );
            tokio::pin!(batch);
            select! {
                result = &mut batch => panic!("batch replied too early: {result:?}"),
                observed = batch_read_rx => observed.unwrap(),
            }
            observed_rx.await.unwrap();
            let single = frontend.send(make_request(3)).await.unwrap();
            assert_eq!(single.id, 3.into());
            reply_batch_tx.send(()).unwrap();
            let responses = batch.await.unwrap();
            assert_eq!(
                responses.iter().map(|reply| reply.id.clone()).collect::<Vec<_>>(),
                [2.into(), 1.into()]
            );
            let malformed = frontend.send_wire_batch(vec![make_request(4), make_request(5)]).await;
            assert!(malformed.unwrap_err().to_string().contains("missing, unknown, or duplicate"));
            assert_eq!(frontend.send(make_request(6)).await.unwrap().id, 6.into());
            tasks.join_next().await.unwrap().unwrap();
        })
        .await
        .expect("IPC framing and concurrent progress");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_disconnected_native_batch_is_returned_to_its_caller_without_replay() {
        use alloy_json_rpc::Request;
        use alloy_pubsub::PubSubConnect;
        use std::time::Duration;
        use tokio::{task::JoinSet, time::timeout};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("batch-disconnect.ipc");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            {
                let (stream, _) = listener.accept().await.unwrap();
                let mut reader = ReadJsonStream::<_, serde_json::Value>::new(stream);
                let batch = reader.next().await.unwrap().unwrap();
                assert_eq!(batch.as_array().unwrap().len(), 2);
            }
            let (stream, _) = listener.accept().await.unwrap();
            let (reader, mut writer) = stream.into_split();
            let mut reader = ReadJsonStream::<_, serde_json::Value>::new(reader);
            let next = reader.next().await.unwrap().unwrap();
            assert_eq!(next["id"], 3, "a disconnected batch must not be replayed");
            writer.write_all(br#"{"jsonrpc":"2.0","id":3,"result":true}"#).await.unwrap();
        });
        let frontend = IpcConnect::new(path).with_wire_batches(true).into_service().await.unwrap();
        let make_request = |id: u64| Request::new("eth_call", id.into(), ()).serialize().unwrap();
        timeout(Duration::from_secs(5), async {
            let result = frontend.send_wire_batch(vec![make_request(1), make_request(2)]).await;
            assert!(result.unwrap_err().as_transport_err().unwrap().is_backend_gone());
            assert_eq!(frontend.send(make_request(3)).await.unwrap().id, 3.into());
            tasks.join_next().await.unwrap().unwrap();
        })
        .await
        .expect("IPC reconnect and independent request");
    }

    const JSON_RPC_ERROR: &[u8] = br#"{
        "jsonrpc": "2.0",
        "id": 1766,
        "error": {
            "code": -32000,
            "message": "filter not found"
        }
    }"#;

    fn serde_frame_end(buf: &[u8]) -> usize {
        alloy_json_rpc::codec::decode_prefix::<Box<RawValue>>(buf)
            .expect("no value")
            .expect("not well-formed")
            .1
    }

    #[test]
    fn frame_scanner_table() {
        struct Case {
            input: &'static [u8],
            expected: Scan,
        }

        let cases = [
            Case { input: b"", expected: Scan::Incomplete },
            Case { input: b"   \n\t", expected: Scan::Incomplete },
            Case { input: br#"{"a":1}"#, expected: Scan::Frame(7) },
            Case { input: br#"[1,2]"#, expected: Scan::Frame(5) },
            Case { input: br#"  {"a":1}"#, expected: Scan::Frame(9) },
            Case { input: br#"{"a":{"b":[1,2]}}"#, expected: Scan::Frame(17) },
            Case { input: br#"{"a":1}{"b":2}"#, expected: Scan::Frame(7) },
            Case { input: br#"{"a":"}][{"}"#, expected: Scan::Frame(12) },
            Case { input: br#"{"a":"\""}"#, expected: Scan::Frame(10) },
            Case { input: br#"{"a":"\\"}"#, expected: Scan::Frame(10) },
            Case { input: b"too many requests", expected: Scan::InvalidStart },
            Case { input: b"1", expected: Scan::InvalidStart },
            Case { input: br#""hi""#, expected: Scan::InvalidStart },
            Case { input: br#"{"a":1"#, expected: Scan::Incomplete },
        ];

        for (i, case) in cases.iter().enumerate() {
            let mut scanner = FrameScanner::default();
            let got = scanner.scan(case.input);
            assert_eq!(got, case.expected, "case {i}: {}", String::from_utf8_lossy(case.input));
        }
    }

    #[test]
    fn frame_scanner_resumes_byte_by_byte() {
        let frame = br#"{"jsonrpc":"2.0","id":1,"result":"0x1"}"#;
        let mut scanner = FrameScanner::default();
        for i in 0..frame.len() {
            let got = scanner.scan(&frame[..=i]);
            if i + 1 < frame.len() {
                assert_eq!(got, Scan::Incomplete, "must not emit before the last byte (i={i})");
            } else {
                assert_eq!(got, Scan::Frame(frame.len()));
            }
        }
        assert_eq!(scanner.examined, frame.len());
    }

    #[test]
    fn frame_scanner_matches_serde_byte_offset() {
        let corpus: &[&[u8]] = &[
            br#"{"jsonrpc":"2.0","id":1,"result":"0xaaa"}"#,
            JSON_RPC_ERROR,
            br#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":{"difficulty":"0x1","uncles":[]}}}"#,
            br#"  {"a":1}"#,
            br#"{"a":1}{"b":2}"#,
            br#"{"s":"quote \" and brace } and bracket ]"}"#,
            br#"{"s":"trailing backslash \\"}"#,
            br#"[1,{"a":[2,3]}]"#,
            br#"{"nested":{"x":[1,{"y":"}"}]}}"#,
        ];

        for raw in corpus {
            let mut scanner = FrameScanner::default();
            let expected = Scan::Frame(serde_frame_end(raw));
            assert_eq!(scanner.scan(raw), expected, "input={}", String::from_utf8_lossy(raw));
        }
    }

    #[test]
    fn frame_scanner_is_linear_on_large_partial_buffer() {
        let mut frame = Vec::from(br#"{"jsonrpc":"2.0","id":1,"result":"0x"#);
        frame.extend(vec![b'0'; 4 * 1024 * 1024]);
        frame.extend_from_slice(br#""}"#);

        let mut scanner = FrameScanner::default();
        const CHUNK: usize = 4096;
        let mut end = Scan::Incomplete;
        for i in (CHUNK..=frame.len()).step_by(CHUNK) {
            end = scanner.scan(&frame[..i]);
        }
        if frame.len() % CHUNK != 0 {
            end = scanner.scan(&frame);
        }
        assert_eq!(end, Scan::Frame(frame.len()));
        assert!(
            scanner.examined <= frame.len().saturating_add(CHUNK),
            "examined {} bytes for a {}-byte frame; scan must be linear",
            scanner.examined,
            frame.len()
        );
        assert!(scanner.examined >= frame.len(), "scanner should inspect every byte of the frame");
    }

    #[test]
    fn frame_scanner_concatenated_small_frames_examine_once() {
        let frame = br#"{"jsonrpc":"2.0","id":1,"result":"0x1"}"#;
        let n = 64usize;
        let mut buf = Vec::with_capacity(frame.len() * n);
        for _ in 0..n {
            buf.extend_from_slice(frame);
        }

        let mut scanner = FrameScanner::default();
        let mut offset = 0usize;
        let mut count = 0usize;
        while offset < buf.len() {
            scanner.reset();
            let Scan::Frame(end) = scanner.scan(&buf[offset..]) else {
                panic!("each concatenated frame is complete");
            };
            offset += end;
            count += 1;
        }

        assert_eq!(count, n);
        assert!(
            scanner.examined >= buf.len(),
            "scanner should inspect every byte ({})",
            scanner.examined
        );
        assert!(
            scanner.examined <= buf.len().saturating_add(n),
            "examined {} bytes for {} bytes of frames; must not rescan",
            scanner.examined,
            buf.len()
        );
    }

    #[tokio::test]
    async fn test_partial_stream() {
        let mock = tokio_test::io::Builder::new()
            // partial object
            .read(b"{\"jsonrpc\":\"2.0\",\"method\":\"eth_subscription\"")
            // trigger pending read
            .wait(std::time::Duration::from_millis(1))
            // complete object
            .read(r#", "params": {"subscription": "0xcd0c3e8af590364c09d0fa6a1210faf5", "result": {"difficulty": "0xd9263f42a87", "uncles": []}} }"#.as_bytes())
            .build();

        let mut reader = ReadJsonStream::<_, PubSubItem>::new(mock);
        poll_fn(|cx| {
            let res = reader.poll_next_unpin(cx);
            assert!(res.is_pending());
            Ready(())
        })
        .await;
        let _obj = reader.next().await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_large_invalid() {
        let mock = tokio_test::io::Builder::new()
            // partial object
            .read(b"{\"jsonrpc\":\"2.0\",\"method\":\"eth_subscription\"")
            // trigger pending read
            .wait(std::time::Duration::from_millis(1))
            // fill buffer with invalid data
            .read(vec![b'a'; CAPACITY].as_ref())
            .build();

        let mut reader = ReadJsonStream::<_, PubSubItem>::new(mock);
        poll_fn(|cx| {
            let res = reader.poll_next_unpin(cx);
            assert!(res.is_pending());
            Ready(())
        })
        .await;
        let obj = reader.next().await.unwrap();
        assert!(obj.is_err());
    }

    #[tokio::test]
    async fn test_large_valid() {
        let header = b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"0x";
        let filling_zeros = header
            .iter()
            .chain(vec![b'0'; CAPACITY - header.len()].iter())
            .copied()
            .collect::<Vec<_>>();

        let first_page = filling_zeros.as_ref();
        let second_page = b"\"}";

        let mock = tokio_test::io::Builder::new()
            // partial object
            .read(first_page)
            // trigger pending read
            .wait(std::time::Duration::from_millis(1))
            // complete object
            .read(second_page)
            .build();

        let mut reader = ReadJsonStream::<_, PubSubItem>::new(mock);
        poll_fn(|cx| {
            let res = reader.poll_next_unpin(cx);
            assert!(res.is_pending());
            Ready(())
        })
        .await;
        let obj = reader.next().await.unwrap();
        assert!(obj.is_ok());
    }

    #[tokio::test]
    async fn json_rpc_error_object_is_pubsub_response() {
        let mock = tokio_test::io::Builder::new().read(JSON_RPC_ERROR).build();
        let mut reader = ReadJsonStream::<_, PubSubItem>::new(mock);
        let item = reader.next().await.expect("framed JSON-RPC error object").unwrap();

        match item {
            PubSubItem::Response(resp) => {
                assert_eq!(resp.id, 1766.into());
                match resp.payload {
                    ResponsePayload::Failure(err) => {
                        assert_eq!(err.code, -32000);
                        assert_eq!(err.message, "filter not found");
                    }
                    ResponsePayload::Success(_) => panic!("expected error payload"),
                }
            }
            _ => panic!("expected response"),
        }
    }

    #[tokio::test]
    async fn concatenated_frames_are_framed_and_parsed() {
        let first = r#"{"jsonrpc":"2.0","id":1,"result":"0xaaa"}"#;
        let second = r#"{"jsonrpc":"2.0","id":2,"result":"0xbbb"}"#;
        let mut body = Vec::new();
        body.extend_from_slice(first.as_bytes());
        body.extend_from_slice(second.as_bytes());

        let mock = tokio_test::io::Builder::new().read(&body).build();
        let mut reader = ReadJsonStream::<_, PubSubItem>::new(mock);
        let item1 = reader.next().await.expect("first frame").unwrap();
        let item2 = reader.next().await.expect("second frame").unwrap();

        match (item1, item2) {
            (PubSubItem::Response(r1), PubSubItem::Response(r2)) => {
                assert_eq!(r1.id, 1.into());
                assert_eq!(r2.id, 2.into());
            }
            _ => panic!("expected two responses"),
        }
    }

    #[tokio::test]
    async fn non_json_body_returns_error() {
        let mock = tokio_test::io::Builder::new().read(b"too many requests").build();
        let mut reader = ReadJsonStream::<_, PubSubItem>::new(mock);
        let err = reader.next().await.unwrap().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(reader.next().await.is_none());
    }

    #[tokio::test]
    async fn wrong_shape_frame_returns_error_instead_of_wedging() {
        // A JSON array of scalars is a valid frame but not a response array.
        // Advancing past it must terminate the stream; the old `is_data`
        // path left the bytes in place and spun.
        let mock = tokio_test::io::Builder::new().read(br#"[1,2,3]"#).build();
        let mut reader = ReadJsonStream::<_, PubSubItem>::new(mock);
        let err = reader.next().await.unwrap().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(err
            .get_ref()
            .unwrap()
            .downcast_ref::<alloy_json_rpc::codec::Error>()
            .unwrap()
            .is_data());
        assert!(reader.next().await.is_none());
    }

    #[tokio::test]
    async fn truncated_frame_returns_unexpected_eof() {
        let mock =
            tokio_test::io::Builder::new().read(br#"{"jsonrpc":"2.0","id":1,"result":"#).build();
        let mut reader = ReadJsonStream::<_, PubSubItem>::new(mock);
        let err = reader.next().await.unwrap().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
        assert!(err
            .get_ref()
            .unwrap()
            .downcast_ref::<alloy_json_rpc::codec::Error>()
            .unwrap()
            .is_eof());
        assert!(reader.next().await.is_none());
    }

    #[tokio::test]
    async fn chunked_large_frame_is_linear() {
        let header = br#"{"jsonrpc":"2.0","id":1,"result":"0x"#;
        let mut frame = Vec::from(*header);
        frame.extend(vec![b'0'; 4 * 1024 * 1024]);
        frame.extend_from_slice(br#""}"#);

        let chunks: Vec<&[u8]> = frame.chunks(4096).collect();
        let mut builder = tokio_test::io::Builder::new();
        for chunk in &chunks {
            builder.read(chunk);
        }
        let mock = builder.build();

        let mut reader = ReadJsonStream::<_, PubSubItem>::new(mock);
        let item = reader.next().await.expect("large frame should parse").unwrap();
        match item {
            PubSubItem::Response(resp) => assert_eq!(resp.id, 1.into()),
            _ => panic!("expected response"),
        }
        let examined = reader.bytes_examined();
        assert!(
            examined <= frame.len().saturating_add(8192),
            "examined {examined} bytes for a {}-byte frame; ReadJsonStream must not re-scan",
            frame.len()
        );
    }

    #[tokio::test]
    async fn clean_eof_and_trailing_whitespace_are_not_errors() {
        for input in [b"".as_slice(), b" \n\r\t"] {
            let mut reader = ReadJsonStream::<_, PubSubItem>::from(input);
            assert!(reader.next().await.is_none());
            assert!(reader.next().await.is_none());
        }

        let mut reader = ReadJsonStream::<_, PubSubItem>::from(
            b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":null} \n".as_slice(),
        );
        assert!(reader.next().await.unwrap().is_ok());
        assert!(reader.next().await.is_none());
    }

    #[tokio::test]
    async fn read_failure_retains_io_error() {
        let mock = tokio_test::io::Builder::new()
            .read_error(std::io::Error::from_raw_os_error(123))
            .build();
        let mut reader = ReadJsonStream::<_, PubSubItem>::from(mock);
        let err = reader.next().await.unwrap().unwrap_err();
        assert_eq!(err.raw_os_error(), Some(123));
        assert!(reader.next().await.is_none());
    }

    #[tokio::test]
    async fn syntax_failure_retains_json_error() {
        let mut reader = ReadJsonStream::<_, PubSubItem>::from(b"{]".as_slice());
        let err = reader.next().await.unwrap().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(err
            .get_ref()
            .unwrap()
            .downcast_ref::<alloy_json_rpc::codec::Error>()
            .unwrap()
            .is_syntax());
        assert!(reader.next().await.is_none());
    }

    #[tokio::test]
    async fn error_after_complete_frame_is_not_silently_truncated() {
        let mut reader = ReadJsonStream::<_, PubSubItem>::from(
            b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":null}{".as_slice(),
        );
        assert!(reader.next().await.unwrap().is_ok());
        assert_eq!(
            reader.next().await.unwrap().unwrap_err().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
        assert!(reader.next().await.is_none());
    }

    #[tokio::test]
    async fn number_split_across_reads_is_not_an_error() {
        // A single read larger than the initial buffer is first probed at
        // exactly `CAPACITY` bytes, here ending right after a decimal point.
        let mut large = Vec::from(br#"{"jsonrpc":"2.0","id":1,"result":{"gasUsedRatio":["#);
        while large.len() + 4 <= CAPACITY - 2 {
            large.extend_from_slice(b"0.5,");
        }
        large.resize(CAPACITY - 2, b' ');
        large.extend_from_slice(b"0.5");
        large.extend(b",0.5".repeat(64));
        large.extend_from_slice(b"]}}");
        assert_eq!(&large[CAPACITY - 2..CAPACITY], b"0.");

        let cases: [&[&[u8]]; 7] = [
            &[br#"{"jsonrpc":"2.0","id":1,"result":{"gasUsedRatio":[0."#, b"5]}}"],
            &[br#"{"jsonrpc":"2.0","id":1,"result":-"#, b"1}"],
            &[br#"{"jsonrpc":"2.0","id":1,"result":1e"#, b"5}"],
            &[br#"{"jsonrpc":"2.0","id":1,"result":1e+"#, b"5}"],
            &[br#"{"jsonrpc":"2.0","id":1,"result":1e-"#, b"5}"],
            &[
                br#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":[0."#,
                b"5]}}",
            ],
            &[&large],
        ];

        for (i, reads) in cases.into_iter().enumerate() {
            let mut builder = tokio_test::io::Builder::new();
            for read in reads {
                builder.read(read);
            }
            let mut reader = ReadJsonStream::<_, PubSubItem>::new(builder.build());
            let item = reader.next().await.unwrap();
            assert!(item.is_ok(), "case {i}: {item:?}");
            assert!(reader.next().await.is_none(), "case {i}");
        }
    }

    #[tokio::test]
    async fn invalid_frame_fails_before_eof() {
        let invalid = br#"{"jsonrpc":"2.0","id":1,"result":[1}"#;
        let valid = br#"{"jsonrpc":"2.0","id":2,"result":"0x"}"#;
        let open = std::time::Duration::from_secs(3600);
        // In one read with the next frame, and with the invalid byte ending a read.
        let mocks = [
            tokio_test::io::Builder::new().read(&[&invalid[..], valid].concat()).wait(open).build(),
            tokio_test::io::Builder::new()
                .read(invalid)
                .wait(std::time::Duration::from_millis(1))
                .read(valid)
                .wait(open)
                .build(),
        ];
        for mock in mocks {
            let mut reader = ReadJsonStream::<_, PubSubItem>::new(mock);
            let item =
                tokio::time::timeout(std::time::Duration::from_secs(10), reader.next()).await;
            let err = item.expect("the invalid frame is held until EOF").unwrap().unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        }
    }
}
