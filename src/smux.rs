//! Pure-Rust Tokio async implementation of `smux` (v1/v2) and `rmux` (v1/v2) wire protocols.
//!
//! Frame header (`8` bytes, little-endian):
//! `[ver: u8 (1|2), cmd: u8, len: u16_le, sid: u32_le]`

use std::collections::{HashMap, VecDeque};
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use sing::{AsyncStream, BoxStream, Socksaddr};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::mpsc;

use crate::session::MuxSession;

const CMD_SYN: u8 = 0;
const CMD_FIN: u8 = 1;
const CMD_PSH: u8 = 2;
const CMD_NOP: u8 = 3;
const CMD_UPD: u8 = 4;
const CMD_PING: u8 = 5;
const CMD_PONG: u8 = 6;

const HEADER_SIZE: usize = 8;
const MAX_FRAME_SIZE: usize = 32768;
const INITIAL_WINDOW: u32 = 262_144;
const MAX_STREAM_BUFFER: u32 = 262_144;

#[derive(Debug, Clone)]
pub struct SmuxConfig {
    pub version: u8,
    pub max_stream_buffer: u32,
    pub keep_alive_interval: Option<Duration>,
    pub keep_alive_timeout: Option<Duration>,
    pub half_close: bool,
}

impl Default for SmuxConfig {
    fn default() -> Self {
        Self {
            version: 1,
            max_stream_buffer: MAX_STREAM_BUFFER,
            keep_alive_interval: None,
            keep_alive_timeout: None,
            half_close: false,
        }
    }
}

struct OutFrame {
    ver: u8,
    cmd: u8,
    sid: u32,
    payload: Vec<u8>,
}

struct StreamState {
    rx_buf: VecDeque<u8>,
    peer_fin: bool,
    local_fin: bool,
    session_dead: bool,
    version: u8,
    num_read: u32,
    unacked_read: u32,
    num_written: u32,
    peer_consumed: u32,
    peer_window: u32,
    read_waker: Option<Waker>,
    write_waker: Option<Waker>,
}

struct SmuxStreamCore {
    sid: u32,
    half_close: bool,
    max_stream_buffer: u32,
    local_addr: Socksaddr,
    remote_addr: Socksaddr,
    state: Mutex<StreamState>,
    tx: mpsc::UnboundedSender<OutFrame>,
    active_count: Arc<AtomicUsize>,
    streams: Arc<Mutex<HashMap<u32, Arc<SmuxStreamCore>>>>,
    removed: AtomicBool,
}

impl SmuxStreamCore {
    fn maybe_cleanup(&self, peer_fin: bool, local_fin: bool) {
        if peer_fin
            && local_fin
            && !self.removed.swap(true, Ordering::AcqRel)
        {
            self.streams.lock().remove(&self.sid);
            self.active_count.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

pub struct SmuxStream {
    core: Arc<SmuxStreamCore>,
    dropped: bool,
}

impl Drop for SmuxStream {
    fn drop(&mut self) {
        if self.dropped {
            return;
        }
        self.dropped = true;
        let (send_fin, ver, peer_fin) = {
            let mut st = self.core.state.lock();
            if !st.local_fin && !st.session_dead {
                st.local_fin = true;
                (true, st.version, st.peer_fin)
            } else {
                (false, st.version, st.peer_fin)
            }
        };
        if send_fin {
            let _ = self.core.tx.send(OutFrame {
                ver,
                cmd: CMD_FIN,
                sid: self.core.sid,
                payload: Vec::new(),
            });
        }
        self.core.maybe_cleanup(peer_fin || !self.core.half_close, true);
    }
}

impl AsyncRead for SmuxStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let mut send_upd: Option<(u8, u32)> = None;
        let res = {
            let mut st = self.core.state.lock();
            if !st.rx_buf.is_empty() {
                let n = buf.remaining().min(st.rx_buf.len());
                let (front, back) = st.rx_buf.as_slices();
                if n <= front.len() {
                    buf.put_slice(&front[..n]);
                } else {
                    let fl = front.len();
                    buf.put_slice(front);
                    buf.put_slice(&back[..n - fl]);
                }
                st.rx_buf.drain(..n);
                st.num_read = st.num_read.wrapping_add(n as u32);
                st.unacked_read = st.unacked_read.saturating_add(n as u32);
                let max_buf = self.core.max_stream_buffer.max(1024);
                if st.version == 2 && st.unacked_read >= (max_buf / 2) {
                    st.unacked_read = 0;
                    send_upd = Some((st.version, st.num_read));
                }
                Poll::Ready(Ok(()))
            } else if st.peer_fin {
                Poll::Ready(Ok(()))
            } else if st.session_dead {
                Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "smux session closed",
                )))
            } else {
                st.read_waker = Some(cx.waker().clone());
                Poll::Pending
            }
        };
        if let Some((ver, consumed)) = send_upd {
            let mut upd = Vec::with_capacity(8);
            upd.extend_from_slice(&consumed.to_le_bytes());
            upd.extend_from_slice(&self.core.max_stream_buffer.max(1024).to_le_bytes());
            let _ = self.core.tx.send(OutFrame {
                ver,
                cmd: CMD_UPD,
                sid: self.core.sid,
                payload: upd,
            });
        }
        res
    }
}

impl AsyncWrite for SmuxStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let (ver, chunk_len) = {
            let mut st = self.core.state.lock();
            if st.session_dead || st.local_fin {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "smux stream write closed",
                )));
            }
            if st.version == 2 {
                let inflight = st.num_written.wrapping_sub(st.peer_consumed);
                let avail = st.peer_window.saturating_sub(inflight) as usize;
                if avail == 0 {
                    st.write_waker = Some(cx.waker().clone());
                    return Poll::Pending;
                }
                let take = data.len().min(avail).min(MAX_FRAME_SIZE);
                st.num_written = st.num_written.wrapping_add(take as u32);
                (st.version, take)
            } else {
                (st.version, data.len().min(MAX_FRAME_SIZE))
            }
        };

        if self
            .core
            .tx
            .send(OutFrame {
                ver,
                cmd: CMD_PSH,
                sid: self.core.sid,
                payload: data[..chunk_len].to_vec(),
            })
            .is_err()
        {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "smux session writer closed",
            )));
        }
        Poll::Ready(Ok(chunk_len))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let (send_fin, ver, peer_fin) = {
            let mut st = self.core.state.lock();
            if !st.local_fin {
                st.local_fin = true;
                if !self.core.half_close {
                    st.peer_fin = true;
                    if let Some(w) = st.read_waker.take() {
                        w.wake();
                    }
                }
                (true, st.version, st.peer_fin)
            } else {
                (false, st.version, st.peer_fin)
            }
        };
        if send_fin {
            let _ = self.core.tx.send(OutFrame {
                ver,
                cmd: CMD_FIN,
                sid: self.core.sid,
                payload: Vec::new(),
            });
        }
        self.core.maybe_cleanup(peer_fin, true);
        Poll::Ready(Ok(()))
    }
}

impl AsyncStream for SmuxStream {
    fn local_addr(&self) -> io::Result<Socksaddr> {
        Ok(self.core.local_addr.clone())
    }

    fn remote_addr(&self) -> io::Result<Socksaddr> {
        Ok(self.core.remote_addr.clone())
    }
}

pub struct SmuxSession {
    is_client: bool,
    version: u8,
    max_stream_buffer: u32,
    half_close: bool,
    local_addr: Socksaddr,
    remote_addr: Socksaddr,
    next_sid: AtomicU32,
    active_count: Arc<AtomicUsize>,
    closed: Arc<AtomicBool>,
    streams: Arc<Mutex<HashMap<u32, Arc<SmuxStreamCore>>>>,
    tx: mpsc::UnboundedSender<OutFrame>,
    accept_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<BoxStream>>,
}

impl SmuxSession {
    pub fn new(conn: BoxStream, is_client: bool, is_rmux: bool) -> Self {
        let cfg = SmuxConfig {
            half_close: is_rmux,
            ..SmuxConfig::default()
        };
        Self::with_config(conn, is_client, is_rmux, cfg)
    }

    pub fn with_config(
        conn: BoxStream,
        is_client: bool,
        is_rmux: bool,
        config: SmuxConfig,
    ) -> Self {
        let version = if config.version == 2 { 2 } else { 1 };
        let max_stream_buffer = config.max_stream_buffer.max(1024);
        let half_close = is_rmux || config.half_close;
        let local_addr = conn.local_addr().unwrap_or_default();
        let remote_addr = conn.remote_addr().unwrap_or_default();
        let (mut rd, mut wr) = tokio::io::split(conn);
        let (tx, mut rx) = mpsc::unbounded_channel::<OutFrame>();
        let (accept_tx, accept_rx) = mpsc::unbounded_channel::<BoxStream>();

        let streams: Arc<Mutex<HashMap<u32, Arc<SmuxStreamCore>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let active_count = Arc::new(AtomicUsize::new(0));
        let closed = Arc::new(AtomicBool::new(false));

        if let Some(ka_interval) = config.keep_alive_interval.filter(|d| !d.is_zero()) {
            let tx_ka = tx.clone();
            let closed_ka = closed.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(ka_interval);
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    if closed_ka.load(Ordering::Acquire) {
                        break;
                    }
                    if tx_ka
                        .send(OutFrame {
                            ver: version,
                            cmd: CMD_NOP,
                            sid: 0,
                            payload: Vec::new(),
                        })
                        .is_err()
                    {
                        break;
                    }
                }
            });
        }

        // Writer task
        let closed_wr = closed.clone();
        let streams_wr = streams.clone();
        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                let mut hdr = [0u8; HEADER_SIZE];
                hdr[0] = frame.ver;
                hdr[1] = frame.cmd;
                hdr[2..4].copy_from_slice(&(frame.payload.len() as u16).to_le_bytes());
                hdr[4..8].copy_from_slice(&frame.sid.to_le_bytes());
                if frame.payload.is_empty() {
                    if wr.write_all(&hdr).await.is_err() {
                        break;
                    }
                } else {
                    let mut combined = Vec::with_capacity(HEADER_SIZE + frame.payload.len());
                    combined.extend_from_slice(&hdr);
                    combined.extend_from_slice(&frame.payload);
                    if wr.write_all(&combined).await.is_err() {
                        break;
                    }
                }
                if wr.flush().await.is_err() {
                    break;
                }
            }
            closed_wr.store(true, Ordering::Release);
            let _ = wr.shutdown().await;
            mark_all_dead(&streams_wr);
        });

        // Reader task
        let closed_rd = closed.clone();
        let streams_rd = streams.clone();
        let tx_rd = tx.clone();
        let active_rd = active_count.clone();
        let l_addr = local_addr.clone();
        let r_addr = remote_addr.clone();
        let idle_timeout = config.keep_alive_timeout.filter(|d| !d.is_zero());
        tokio::spawn(async move {
            let mut hdr = [0u8; HEADER_SIZE];
            loop {
                let read_res = match idle_timeout {
                    Some(dur) => match tokio::time::timeout(dur, rd.read_exact(&mut hdr)).await {
                        Ok(r) => r,
                        Err(_) => break,
                    },
                    None => rd.read_exact(&mut hdr).await,
                };
                if read_res.is_err() {
                    break;
                }
                let ver = hdr[0];
                if ver != 1 && ver != 2 {
                    break;
                }
                let cmd = hdr[1];
                let len = usize::from(u16::from_le_bytes([hdr[2], hdr[3]]));
                let sid = u32::from_le_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);

                let mut payload = vec![0u8; len];
                if len > 0 && rd.read_exact(&mut payload).await.is_err() {
                    break;
                }

                match cmd {
                    CMD_SYN => {
                        let core = {
                            let mut map = streams_rd.lock();
                            if let std::collections::hash_map::Entry::Vacant(entry) = map.entry(sid)
                            {
                                active_rd.fetch_add(1, Ordering::Relaxed);
                                let c = Arc::new(SmuxStreamCore {
                                    sid,
                                    half_close,
                                    max_stream_buffer,
                                    local_addr: l_addr.clone(),
                                    remote_addr: r_addr.clone(),
                                    state: Mutex::new(StreamState {
                                        rx_buf: VecDeque::new(),
                                        peer_fin: false,
                                        local_fin: false,
                                        session_dead: false,
                                        version: ver,
                                        num_read: 0,
                                        unacked_read: 0,
                                        num_written: 0,
                                        peer_consumed: 0,
                                        peer_window: INITIAL_WINDOW,
                                        read_waker: None,
                                        write_waker: None,
                                    }),
                                    tx: tx_rd.clone(),
                                    active_count: active_rd.clone(),
                                    streams: streams_rd.clone(),
                                    removed: AtomicBool::new(false),
                                });
                                entry.insert(c.clone());
                                Some(c)
                            } else {
                                None
                            }
                        };
                        if let Some(c) = core {
                            let stream: BoxStream = Box::new(SmuxStream {
                                core: c,
                                dropped: false,
                            });
                            if accept_tx.send(stream).is_err() {
                                break;
                            }
                        }
                    }
                    CMD_FIN => {
                        let core = streams_rd.lock().get(&sid).cloned();
                        if let Some(c) = core {
                            let local_fin = {
                                let mut st = c.state.lock();
                                st.peer_fin = true;
                                if !half_close {
                                    st.local_fin = true;
                                }
                                if let Some(w) = st.read_waker.take() {
                                    w.wake();
                                }
                                if !half_close
                                    && let Some(w) = st.write_waker.take()
                                {
                                    w.wake();
                                }
                                st.local_fin
                            };
                            c.maybe_cleanup(true, local_fin);
                        }
                    }
                    CMD_PSH => {
                        if payload.is_empty() {
                            continue;
                        }
                        let core = streams_rd.lock().get(&sid).cloned();
                        if let Some(c) = core {
                            let mut st = c.state.lock();
                            st.version = ver;
                            if !st.peer_fin {
                                st.rx_buf.extend(payload);
                                if let Some(w) = st.read_waker.take() {
                                    w.wake();
                                }
                            }
                        }
                    }
                    CMD_UPD => {
                        if payload.len() >= 8 {
                            let consumed = u32::from_le_bytes([
                                payload[0], payload[1], payload[2], payload[3],
                            ]);
                            let window = u32::from_le_bytes([
                                payload[4], payload[5], payload[6], payload[7],
                            ]);
                            let core = streams_rd.lock().get(&sid).cloned();
                            if let Some(c) = core {
                                let mut st = c.state.lock();
                                st.version = 2;
                                st.peer_consumed = consumed;
                                st.peer_window = window;
                                if let Some(w) = st.write_waker.take() {
                                    w.wake();
                                }
                            }
                        }
                    }
                    CMD_PING if is_rmux => {
                        let _ = tx_rd.send(OutFrame {
                            ver,
                            cmd: CMD_PONG,
                            sid,
                            payload,
                        });
                    }
                    CMD_NOP | CMD_PING | CMD_PONG => {}
                    _ => break,
                }
            }
            closed_rd.store(true, Ordering::Release);
            mark_all_dead(&streams_rd);
        });

        Self {
            is_client,
            version,
            max_stream_buffer,
            half_close,
            local_addr,
            remote_addr,
            next_sid: AtomicU32::new(if is_client { 3 } else { 2 }),
            active_count,
            closed,
            streams,
            tx,
            accept_rx: tokio::sync::Mutex::new(accept_rx),
        }
    }
}

fn mark_all_dead(streams: &Mutex<HashMap<u32, Arc<SmuxStreamCore>>>) {
    let all: Vec<Arc<SmuxStreamCore>> = {
        let mut map = streams.lock();
        let v = map.values().cloned().collect();
        map.clear();
        v
    };
    for c in all {
        let mut st = c.state.lock();
        st.session_dead = true;
        if let Some(w) = st.read_waker.take() {
            w.wake();
        }
        if let Some(w) = st.write_waker.take() {
            w.wake();
        }
    }
}

#[async_trait]
impl MuxSession for SmuxSession {
    async fn open_stream(&self) -> io::Result<BoxStream> {
        if self.closed.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "smux session closed",
            ));
        }
        let sid = self.next_sid.fetch_add(2, Ordering::Relaxed);
        let _ = self.is_client;
        self.active_count.fetch_add(1, Ordering::Relaxed);
        let core = Arc::new(SmuxStreamCore {
            sid,
            half_close: self.half_close,
            max_stream_buffer: self.max_stream_buffer,
            local_addr: self.local_addr.clone(),
            remote_addr: self.remote_addr.clone(),
            state: Mutex::new(StreamState {
                rx_buf: VecDeque::new(),
                peer_fin: false,
                local_fin: false,
                session_dead: false,
                version: self.version,
                num_read: 0,
                unacked_read: 0,
                num_written: 0,
                peer_consumed: 0,
                peer_window: INITIAL_WINDOW,
                read_waker: None,
                write_waker: None,
            }),
            tx: self.tx.clone(),
            active_count: self.active_count.clone(),
            streams: self.streams.clone(),
            removed: AtomicBool::new(false),
        });
        self.streams.lock().insert(sid, core.clone());
        if self
            .tx
            .send(OutFrame {
                ver: self.version,
                cmd: CMD_SYN,
                sid,
                payload: Vec::new(),
            })
            .is_err()
        {
            self.streams.lock().remove(&sid);
            self.active_count.fetch_sub(1, Ordering::Relaxed);
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "smux session closed",
            ));
        }
        Ok(Box::new(SmuxStream {
            core,
            dropped: false,
        }))
    }

    async fn accept_stream(&self) -> io::Result<BoxStream> {
        let mut rx = self.accept_rx.lock().await;
        rx.recv().await.ok_or_else(|| {
            io::Error::new(io::ErrorKind::UnexpectedEof, "smux session closed")
        })
    }

    fn num_streams(&self) -> usize {
        self.active_count.load(Ordering::Relaxed)
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn can_take_new_request(&self) -> bool {
        !self.is_closed()
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        mark_all_dead(&self.streams);
    }
}
