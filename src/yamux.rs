//! Pure-Rust Tokio async HashiCorp Yamux v0 implementation with Hiddify's dynamic
//! stream receive-window scaling (`h_yamux.go`: 1 MiB normally, 256 KiB under low-memory / iOS limit).
//!
//! Frame header (`12` bytes, big-endian):
//! `[ver: 0, type: u8, flags: u16_be, sid: u32_be, length: u32_be]`

use std::collections::{HashMap, VecDeque};
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use async_trait::async_trait;
use parking_lot::Mutex;
use sing::buf::is_low_memory;
use sing::service::memory_limit_bytes;
use sing::{AsyncStream, BoxStream, Socksaddr};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::mpsc;

use crate::session::MuxSession;

const YAMUX_VERSION: u8 = 0;

const TYPE_DATA: u8 = 0x0;
const TYPE_WINDOW_UPDATE: u8 = 0x1;
const TYPE_PING: u8 = 0x2;
const TYPE_GO_AWAY: u8 = 0x3;

const FLAG_SYN: u16 = 0x1;
const FLAG_ACK: u16 = 0x2;
const FLAG_FIN: u16 = 0x4;
const FLAG_RST: u16 = 0x8;

const HEADER_SIZE: usize = 12;
pub const INITIAL_STREAM_WINDOW: u32 = 256 * 1024;
pub const HIDDIFY_MAX_STREAM_WINDOW: u32 = 1 << 20;
const MAX_WRITE_CHUNK: usize = 32768;

/// Hiddify's dynamic yamux stream receive window (`h_yamux.go` parity):
/// returns `1 MiB` (`1 << 20`) normally, or `256 KiB` when low-memory mode or an explicit memory
/// limit (e.g., iOS 50 MB NetworkExtension) is active.
#[inline]
pub fn h_yamux_stream_window() -> u32 {
    let limit = memory_limit_bytes();
    if is_low_memory() || (limit > 0 && limit < u64::MAX) {
        INITIAL_STREAM_WINDOW
    } else {
        HIDDIFY_MAX_STREAM_WINDOW
    }
}

struct OutYamuxFrame {
    ftype: u8,
    flags: u16,
    sid: u32,
    length: u32,
    payload: Vec<u8>,
}

struct YamuxStreamState {
    rx_buf: VecDeque<u8>,
    recv_window: u32,
    max_recv_window: u32,
    send_window: u32,
    syn_sent: bool,
    ack_sent: bool,
    peer_fin: bool,
    local_fin: bool,
    rst: bool,
    session_dead: bool,
    read_waker: Option<Waker>,
    write_waker: Option<Waker>,
}

struct YamuxStreamCore {
    sid: u32,
    local_addr: Socksaddr,
    remote_addr: Socksaddr,
    state: Mutex<YamuxStreamState>,
    tx: mpsc::UnboundedSender<OutYamuxFrame>,
    active_count: Arc<AtomicUsize>,
    streams: Arc<Mutex<HashMap<u32, Arc<YamuxStreamCore>>>>,
    removed: AtomicBool,
}

impl YamuxStreamCore {
    fn maybe_cleanup(&self, done: bool) {
        if done && !self.removed.swap(true, Ordering::AcqRel) {
            self.streams.lock().remove(&self.sid);
            self.active_count.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

pub struct YamuxStream {
    core: Arc<YamuxStreamCore>,
    dropped: bool,
}

impl Drop for YamuxStream {
    fn drop(&mut self) {
        if self.dropped {
            return;
        }
        self.dropped = true;
        let (frame, cleanup) = {
            let mut st = self.core.state.lock();
            if st.session_dead || st.rst {
                (None, true)
            } else if !st.local_fin {
                st.local_fin = true;
                let mut flags = FLAG_FIN;
                if !st.syn_sent && !st.ack_sent {
                    flags |= FLAG_ACK;
                    st.ack_sent = true;
                }
                (
                    Some(OutYamuxFrame {
                        ftype: TYPE_WINDOW_UPDATE,
                        flags,
                        sid: self.core.sid,
                        length: 0,
                        payload: Vec::new(),
                    }),
                    st.peer_fin,
                )
            } else {
                (None, st.peer_fin)
            }
        };
        if let Some(f) = frame {
            let _ = self.core.tx.send(f);
        }
        self.core.maybe_cleanup(cleanup);
    }
}

impl AsyncRead for YamuxStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let mut window_delta: Option<(u16, u32)> = None;
        let poll = {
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

                let buffered = st.rx_buf.len() as u32;
                let target = st.max_recv_window;
                let current_advertised = st.recv_window + buffered;
                if !st.peer_fin
                    && !st.rst
                    && target > current_advertised
                    && (target - current_advertised) >= (target / 2)
                {
                    let delta = target - current_advertised;
                    st.recv_window += delta;
                    let mut flags = 0u16;
                    if !st.syn_sent && !st.ack_sent {
                        flags |= FLAG_ACK;
                        st.ack_sent = true;
                    }
                    window_delta = Some((flags, delta));
                }
                Poll::Ready(Ok(()))
            } else if st.rst {
                Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "yamux stream reset by peer",
                )))
            } else if st.peer_fin {
                Poll::Ready(Ok(()))
            } else if st.session_dead {
                Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "yamux session closed",
                )))
            } else {
                st.read_waker = Some(cx.waker().clone());
                Poll::Pending
            }
        };
        if let Some((flags, delta)) = window_delta {
            let _ = self.core.tx.send(OutYamuxFrame {
                ftype: TYPE_WINDOW_UPDATE,
                flags,
                sid: self.core.sid,
                length: delta,
                payload: Vec::new(),
            });
        }
        poll
    }
}

impl AsyncWrite for YamuxStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let (flags, chunk_len) = {
            let mut st = self.core.state.lock();
            if st.rst {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "yamux stream reset",
                )));
            }
            if st.session_dead || st.local_fin {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "yamux stream write closed",
                )));
            }
            if st.send_window == 0 {
                st.write_waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            let take = data
                .len()
                .min(st.send_window as usize)
                .min(MAX_WRITE_CHUNK);
            st.send_window -= take as u32;
            let mut fl = 0u16;
            if !st.syn_sent && !st.ack_sent {
                fl |= FLAG_ACK;
                st.ack_sent = true;
            }
            (fl, take)
        };

        if self
            .core
            .tx
            .send(OutYamuxFrame {
                ftype: TYPE_DATA,
                flags,
                sid: self.core.sid,
                length: chunk_len as u32,
                payload: data[..chunk_len].to_vec(),
            })
            .is_err()
        {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "yamux session closed",
            )));
        }
        Poll::Ready(Ok(chunk_len))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let (frame, peer_fin) = {
            let mut st = self.core.state.lock();
            if !st.local_fin && !st.rst && !st.session_dead {
                st.local_fin = true;
                let mut flags = FLAG_FIN;
                if !st.syn_sent && !st.ack_sent {
                    flags |= FLAG_ACK;
                    st.ack_sent = true;
                }
                (
                    Some(OutYamuxFrame {
                        ftype: TYPE_WINDOW_UPDATE,
                        flags,
                        sid: self.core.sid,
                        length: 0,
                        payload: Vec::new(),
                    }),
                    st.peer_fin,
                )
            } else {
                (None, st.peer_fin)
            }
        };
        if let Some(f) = frame {
            let _ = self.core.tx.send(f);
        }
        self.core.maybe_cleanup(peer_fin);
        Poll::Ready(Ok(()))
    }
}

impl AsyncStream for YamuxStream {
    fn local_addr(&self) -> io::Result<Socksaddr> {
        Ok(self.core.local_addr.clone())
    }

    fn remote_addr(&self) -> io::Result<Socksaddr> {
        Ok(self.core.remote_addr.clone())
    }
}

pub struct YamuxSession {
    local_addr: Socksaddr,
    remote_addr: Socksaddr,
    next_sid: AtomicU32,
    active_count: Arc<AtomicUsize>,
    closed: Arc<AtomicBool>,
    goaway_received: Arc<AtomicBool>,
    streams: Arc<Mutex<HashMap<u32, Arc<YamuxStreamCore>>>>,
    tx: mpsc::UnboundedSender<OutYamuxFrame>,
    accept_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<BoxStream>>,
}

impl YamuxSession {
    pub fn new(conn: BoxStream, is_client: bool) -> Self {
        let local_addr = conn.local_addr().unwrap_or_default();
        let remote_addr = conn.remote_addr().unwrap_or_default();
        let max_win = h_yamux_stream_window();
        let (mut rd, mut wr) = tokio::io::split(conn);
        let (tx, mut rx) = mpsc::unbounded_channel::<OutYamuxFrame>();
        let (accept_tx, accept_rx) = mpsc::unbounded_channel::<BoxStream>();

        let streams: Arc<Mutex<HashMap<u32, Arc<YamuxStreamCore>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let active_count = Arc::new(AtomicUsize::new(0));
        let closed = Arc::new(AtomicBool::new(false));
        let goaway_received = Arc::new(AtomicBool::new(false));

        let closed_wr = closed.clone();
        let streams_wr = streams.clone();
        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                let mut hdr = [0u8; HEADER_SIZE];
                hdr[0] = YAMUX_VERSION;
                hdr[1] = frame.ftype;
                hdr[2..4].copy_from_slice(&frame.flags.to_be_bytes());
                hdr[4..8].copy_from_slice(&frame.sid.to_be_bytes());
                hdr[8..12].copy_from_slice(&frame.length.to_be_bytes());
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
            mark_all_yamux_dead(&streams_wr);
        });

        let closed_rd = closed.clone();
        let goaway_rd = goaway_received.clone();
        let streams_rd = streams.clone();
        let tx_rd = tx.clone();
        let active_rd = active_count.clone();
        let l_addr = local_addr.clone();
        let r_addr = remote_addr.clone();
        tokio::spawn(async move {
            let mut hdr = [0u8; HEADER_SIZE];
            loop {
                if rd.read_exact(&mut hdr).await.is_err() {
                    break;
                }
                if hdr[0] != YAMUX_VERSION {
                    break;
                }
                let ftype = hdr[1];
                let flags = u16::from_be_bytes([hdr[2], hdr[3]]);
                let sid = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
                let length = u32::from_be_bytes([hdr[8], hdr[9], hdr[10], hdr[11]]);

                let mut payload = if ftype == TYPE_DATA && length > 0 {
                    if length > 16 * 1024 * 1024 {
                        break;
                    }
                    let mut p = vec![0u8; length as usize];
                    if rd.read_exact(&mut p).await.is_err() {
                        break;
                    }
                    p
                } else {
                    Vec::new()
                };

                match ftype {
                    TYPE_PING => {
                        if (flags & FLAG_SYN) != 0 {
                            let _ = tx_rd.send(OutYamuxFrame {
                                ftype: TYPE_PING,
                                flags: FLAG_ACK,
                                sid: 0,
                                length,
                                payload: Vec::new(),
                            });
                        }
                    }
                    TYPE_GO_AWAY => {
                        goaway_rd.store(true, Ordering::Release);
                        if length != 0 {
                            break;
                        }
                    }
                    TYPE_DATA | TYPE_WINDOW_UPDATE => {
                        if sid == 0 {
                            continue;
                        }
                        let mut newly_accepted: Option<(Arc<YamuxStreamCore>, u32)> = None;
                        let core = {
                            let mut map = streams_rd.lock();
                            if let Some(existing) = map.get(&sid) {
                                Some(existing.clone())
                            } else if (flags & FLAG_SYN) != 0 {
                                active_rd.fetch_add(1, Ordering::Relaxed);
                                let upgrade_delta = max_win.saturating_sub(INITIAL_STREAM_WINDOW);
                                let init_recv = INITIAL_STREAM_WINDOW + upgrade_delta;
                                let c = Arc::new(YamuxStreamCore {
                                    sid,
                                    local_addr: l_addr.clone(),
                                    remote_addr: r_addr.clone(),
                                    state: Mutex::new(YamuxStreamState {
                                        rx_buf: VecDeque::new(),
                                        recv_window: init_recv,
                                        max_recv_window: max_win,
                                        send_window: INITIAL_STREAM_WINDOW,
                                        syn_sent: false,
                                        ack_sent: true,
                                        peer_fin: false,
                                        local_fin: false,
                                        rst: false,
                                        session_dead: false,
                                        read_waker: None,
                                        write_waker: None,
                                    }),
                                    tx: tx_rd.clone(),
                                    active_count: active_rd.clone(),
                                    streams: streams_rd.clone(),
                                    removed: AtomicBool::new(false),
                                });
                                map.insert(sid, c.clone());
                                newly_accepted = Some((c.clone(), upgrade_delta));
                                Some(c)
                            } else {
                                None
                            }
                        };

                        if let Some((c, delta)) = newly_accepted {
                            let _ = tx_rd.send(OutYamuxFrame {
                                ftype: TYPE_WINDOW_UPDATE,
                                flags: FLAG_ACK,
                                sid,
                                length: delta,
                                payload: Vec::new(),
                            });
                            let stream: BoxStream = Box::new(YamuxStream {
                                core: c,
                                dropped: false,
                            });
                            if accept_tx.send(stream).is_err() {
                                break;
                            }
                        }

                        let Some(c) = core else {
                            if (flags & FLAG_RST) == 0 && (flags & FLAG_FIN) == 0 {
                                let _ = tx_rd.send(OutYamuxFrame {
                                    ftype: TYPE_WINDOW_UPDATE,
                                    flags: FLAG_RST,
                                    sid,
                                    length: 0,
                                    payload: Vec::new(),
                                });
                            }
                            continue;
                        };

                        let cleanup_done = {
                            let mut st = c.state.lock();
                            if ftype == TYPE_WINDOW_UPDATE && length > 0 {
                                st.send_window = st.send_window.saturating_add(length);
                                if let Some(w) = st.write_waker.take() {
                                    w.wake();
                                }
                            }
                            if ftype == TYPE_DATA && !payload.is_empty() && !st.peer_fin && !st.rst {
                                let plen = payload.len() as u32;
                                st.recv_window = st.recv_window.saturating_sub(plen);
                                st.rx_buf.extend(std::mem::take(&mut payload));
                                if let Some(w) = st.read_waker.take() {
                                    w.wake();
                                }
                            }
                            if (flags & FLAG_FIN) != 0 {
                                st.peer_fin = true;
                                if let Some(w) = st.read_waker.take() {
                                    w.wake();
                                }
                            }
                            if (flags & FLAG_RST) != 0 {
                                st.rst = true;
                                st.local_fin = true;
                                st.peer_fin = true;
                                if let Some(w) = st.read_waker.take() {
                                    w.wake();
                                }
                                if let Some(w) = st.write_waker.take() {
                                    w.wake();
                                }
                            }
                            st.rst || (st.peer_fin && st.local_fin)
                        };
                        c.maybe_cleanup(cleanup_done);
                    }
                    _ => break,
                }
            }
            closed_rd.store(true, Ordering::Release);
            mark_all_yamux_dead(&streams_rd);
        });

        Self {
            local_addr,
            remote_addr,
            next_sid: AtomicU32::new(if is_client { 1 } else { 2 }),
            active_count,
            closed,
            goaway_received,
            streams,
            tx,
            accept_rx: tokio::sync::Mutex::new(accept_rx),
        }
    }
}

fn mark_all_yamux_dead(streams: &Mutex<HashMap<u32, Arc<YamuxStreamCore>>>) {
    let all: Vec<Arc<YamuxStreamCore>> = {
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
impl MuxSession for YamuxSession {
    async fn open_stream(&self) -> io::Result<BoxStream> {
        if self.closed.load(Ordering::Acquire) || self.goaway_received.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "yamux session closed",
            ));
        }
        let sid = self.next_sid.fetch_add(2, Ordering::Relaxed);
        let max_win = h_yamux_stream_window();
        let upgrade_delta = max_win.saturating_sub(INITIAL_STREAM_WINDOW);
        let init_recv = INITIAL_STREAM_WINDOW + upgrade_delta;

        self.active_count.fetch_add(1, Ordering::Relaxed);
        let core = Arc::new(YamuxStreamCore {
            sid,
            local_addr: self.local_addr.clone(),
            remote_addr: self.remote_addr.clone(),
            state: Mutex::new(YamuxStreamState {
                rx_buf: VecDeque::new(),
                recv_window: init_recv,
                max_recv_window: max_win,
                send_window: INITIAL_STREAM_WINDOW,
                syn_sent: true,
                ack_sent: false,
                peer_fin: false,
                local_fin: false,
                rst: false,
                session_dead: false,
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
            .send(OutYamuxFrame {
                ftype: TYPE_WINDOW_UPDATE,
                flags: FLAG_SYN,
                sid,
                length: upgrade_delta,
                payload: Vec::new(),
            })
            .is_err()
        {
            self.streams.lock().remove(&sid);
            self.active_count.fetch_sub(1, Ordering::Relaxed);
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "yamux session closed",
            ));
        }

        Ok(Box::new(YamuxStream {
            core,
            dropped: false,
        }))
    }

    async fn accept_stream(&self) -> io::Result<BoxStream> {
        let mut rx = self.accept_rx.lock().await;
        rx.recv().await.ok_or_else(|| {
            io::Error::new(io::ErrorKind::UnexpectedEof, "yamux session closed")
        })
    }

    fn num_streams(&self) -> usize {
        self.active_count.load(Ordering::Relaxed)
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn can_take_new_request(&self) -> bool {
        !self.is_closed() && !self.goaway_received.load(Ordering::Acquire)
    }

    fn close(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            let _ = self.tx.send(OutYamuxFrame {
                ftype: TYPE_GO_AWAY,
                flags: 0,
                sid: 0,
                length: 0,
                payload: Vec::new(),
            });
            mark_all_yamux_dead(&self.streams);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sing::buf::set_low_memory;
    use sing::service::set_memory_limit_bytes;

    #[test]
    fn test_h_yamux_stream_window() {
        set_low_memory(false);
        set_memory_limit_bytes(0);
        assert_eq!(h_yamux_stream_window(), 1 << 20);
        set_memory_limit_bytes(u64::MAX);
        assert_eq!(h_yamux_stream_window(), 1 << 20);

        set_low_memory(true);
        assert_eq!(h_yamux_stream_window(), 256 * 1024);
        set_low_memory(false);

        set_memory_limit_bytes(50 * 1024 * 1024);
        assert_eq!(h_yamux_stream_window(), 256 * 1024);
        set_memory_limit_bytes(0);
    }
}
