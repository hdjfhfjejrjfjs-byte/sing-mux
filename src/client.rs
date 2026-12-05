use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use parking_lot::Mutex;
use sing::logger::nop_logger;
use sing::{ArcPacketConn, BoxStream, CancelToken, Dialer, Logger, Socksaddr, SystemDialer};
use tokio::io::AsyncWriteExt;

use crate::conn::{MuxClientPacketConn, MuxClientStream};
use crate::padding::PaddingStream;
use crate::protocol::{
    BRUTAL_EXCHANGE_DOMAIN, BrutalOptions, MuxProtocol, ProtocolStream, Request, TCP_TIMEOUT,
    VERSION_0, VERSION_1, encode_brutal_request, mux_destination, read_brutal_response,
};
use crate::session::{MuxSession, new_client_session};

pub struct Options {
    pub dialer: Option<Arc<dyn Dialer>>,
    pub logger: Option<Arc<dyn Logger>>,
    pub protocol: String,
    pub max_connections: usize,
    pub min_streams: usize,
    pub max_streams: usize,
    pub padding: bool,
    pub brutal: BrutalOptions,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            dialer: None,
            logger: None,
            protocol: "h2mux".to_string(),
            max_connections: 0,
            min_streams: 0,
            max_streams: 0,
            padding: false,
            brutal: BrutalOptions::default(),
        }
    }
}

struct PooledSession {
    session: Box<dyn MuxSession>,
    streams: AtomicUsize,
    removed: AtomicBool,
}

pub struct Client {
    dialer: Arc<dyn Dialer>,
    logger: Arc<dyn Logger>,
    protocol: MuxProtocol,
    max_connections: usize,
    min_streams: usize,
    max_streams: usize,
    padding: bool,
    brutal: BrutalOptions,
    close_idle: Arc<AtomicBool>,
    pool: Arc<Mutex<Vec<Arc<PooledSession>>>>,
    offer_gate: tokio::sync::Mutex<()>,
}

impl Client {
    pub fn new(options: Options) -> io::Result<Self> {
        let protocol = MuxProtocol::parse(&options.protocol)?;
        Ok(Self {
            dialer: options
                .dialer
                .unwrap_or_else(|| Arc::new(SystemDialer::default())),
            logger: options.logger.unwrap_or_else(nop_logger),
            protocol,
            max_connections: options.max_connections,
            min_streams: options.min_streams,
            max_streams: options.max_streams,
            padding: options.padding,
            brutal: options.brutal,
            close_idle: Arc::new(AtomicBool::new(false)),
            pool: Arc::new(Mutex::new(Vec::new())),
            offer_gate: tokio::sync::Mutex::new(()),
        })
    }

    pub fn protocol(&self) -> MuxProtocol {
        self.protocol
    }

    fn select_session(&self, sessions: &[Arc<PooledSession>]) -> Option<Arc<PooledSession>> {
        if self.brutal.enabled {
            return sessions.first().cloned();
        }
        let best = sessions
            .iter()
            .filter(|s| s.session.can_take_new_request())
            .min_by_key(|s| s.streams.load(Ordering::Relaxed))?;

        let count = best.streams.load(Ordering::Relaxed);
        if count == 0 {
            return Some(best.clone());
        }
        if self.max_connections > 0 {
            if sessions.len() >= self.max_connections || count < self.min_streams {
                return Some(best.clone());
            }
        } else {
            let limit = if self.max_streams > 0 {
                self.max_streams
            } else if self.min_streams > 0 {
                self.min_streams
            } else {
                8
            };
            if count < limit {
                return Some(best.clone());
            }
        }
        None
    }

    async fn offer_new(&self, cancel: &CancelToken) -> io::Result<Arc<PooledSession>> {
        let dial_and_setup = async {
            let mux_dst = mux_destination();
            let raw_conn = self.dialer.dial_stream(cancel, &mux_dst).await?;

            let version = if self.padding { VERSION_1 } else { VERSION_0 };
            let proto_conn: BoxStream = Box::new(ProtocolStream::new(
                raw_conn,
                Request {
                    version,
                    protocol: self.protocol,
                    padding: self.padding,
                },
            ));
            let framed_conn: BoxStream = if self.padding {
                Box::new(PaddingStream::new(proto_conn))
            } else {
                proto_conn
            };

            let session = new_client_session(framed_conn, self.protocol).await?;
            if self.brutal.enabled {
                let exch = async {
                    let exch_stream = session.open_stream().await?;
                    let mut brutal_conn = MuxClientStream::new(
                        exch_stream,
                        Socksaddr::from_host_port(BRUTAL_EXCHANGE_DOMAIN, 0),
                        None,
                    );
                    let req_bytes = encode_brutal_request(self.brutal.receive_bps);
                    brutal_conn
                        .write_all(&req_bytes)
                        .await
                        .map_err(|e| io::Error::other(format!("brutal exchange write: {e}")))?;
                    let _ = brutal_conn.flush().await;
                    let server_recv_bps = read_brutal_response(&mut brutal_conn)
                        .await
                        .map_err(|e| io::Error::other(format!("brutal exchange read: {e}")))?;
                    let _ = brutal_conn.shutdown().await;
                    let agreed_send = self.brutal.send_bps.min(server_recv_bps);
                    self.logger.debug(&format!(
                        "sing-mux brutal negotiated send_bps={agreed_send}"
                    ));
                    Ok::<(), io::Error>(())
                };
                if let Err(e) = exch.await {
                    session.close();
                    return Err(e);
                }
            }

            Ok(Arc::new(PooledSession {
                session,
                streams: AtomicUsize::new(0),
                removed: AtomicBool::new(false),
            }))
        };

        tokio::select! {
            _ = cancel.cancelled() => Err(io::Error::new(
                io::ErrorKind::Interrupted,
                cancel.cause().unwrap_or_else(|| "mux dial cancelled".to_string()),
            )),
            res = tokio::time::timeout(TCP_TIMEOUT, dial_and_setup) => {
                res.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "mux dial timeout"))?
            }
        }
    }

    async fn offer(&self, cancel: &CancelToken) -> io::Result<Arc<PooledSession>> {
        let _guard = self.offer_gate.lock().await;
        let existing = {
            let mut list = self.pool.lock();
            list.retain(|entry| {
                if entry.session.is_closed() {
                    entry.removed.store(true, Ordering::Release);
                    entry.session.close();
                    false
                } else {
                    true
                }
            });
            self.select_session(&list)
        };

        if let Some(chosen) = existing {
            chosen.streams.fetch_add(1, Ordering::Relaxed);
            return Ok(chosen);
        }

        let created = self.offer_new(cancel).await?;
        created.streams.fetch_add(1, Ordering::Relaxed);
        self.pool.lock().push(created.clone());
        Ok(created)
    }

    fn release_pooled(
        pool: &Mutex<Vec<Arc<PooledSession>>>,
        close_idle: &AtomicBool,
        entry: &Arc<PooledSession>,
        keep_session: bool,
    ) {
        let prev = entry.streams.fetch_sub(1, Ordering::AcqRel);
        if prev > 1 || keep_session || !close_idle.load(Ordering::Acquire) {
            return;
        }
        if !entry.removed.swap(true, Ordering::AcqRel) {
            pool.lock().retain(|it| !Arc::ptr_eq(it, entry));
            entry.session.close();
        }
    }

    async fn open_raw_stream(
        &self,
        cancel: &CancelToken,
        keep_session: bool,
    ) -> io::Result<(BoxStream, Box<dyn FnOnce() + Send + Sync>)> {
        let mut last_err = None;
        for _ in 0..2 {
            if cancel.is_cancelled() {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    cancel.cause().unwrap_or_else(|| "mux cancelled".to_string()),
                ));
            }
            let entry = match self.offer(cancel).await {
                Ok(s) => s,
                Err(e) => {
                    last_err = Some(e);
                    continue;
                }
            };
            match entry.session.open_stream().await {
                Ok(stream) => {
                    let pool = self.pool.clone();
                    let close_idle = self.close_idle.clone();
                    let hook = Box::new(move || {
                        Self::release_pooled(&pool, &close_idle, &entry, keep_session);
                    });
                    return Ok((stream, hook));
                }
                Err(e) => {
                    Self::release_pooled(&self.pool, &self.close_idle, &entry, false);
                    last_err = Some(e);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| io::Error::other("mux open_stream failed")))
    }

    pub async fn dial_mux_stream(
        &self,
        cancel: &CancelToken,
        destination: &Socksaddr,
        keep_session: bool,
    ) -> io::Result<BoxStream> {
        let (raw, on_drop) = self.open_raw_stream(cancel, keep_session).await?;
        Ok(Box::new(MuxClientStream::new(
            raw,
            destination.clone(),
            Some(on_drop),
        )))
    }

    /// Opens a single-destination mux UDP packet stream (`DialContext("udp", dst)` parity).
    pub async fn dial_udp_packet_conn(
        &self,
        cancel: &CancelToken,
        destination: &Socksaddr,
    ) -> io::Result<ArcPacketConn> {
        let (raw, on_drop) = self.open_raw_stream(cancel, false).await?;
        Ok(Arc::new(MuxClientPacketConn::new(
            raw,
            destination.clone(),
            false,
            Some(on_drop),
        )))
    }

    pub fn reset(&self) {
        let drained: Vec<Arc<PooledSession>> = {
            let mut list = self.pool.lock();
            std::mem::take(&mut *list)
        };
        for entry in drained {
            entry.removed.store(true, Ordering::Release);
            entry.session.close();
        }
    }

    pub fn close_idle_connections(&self) {
        let idle: Vec<Arc<PooledSession>> = {
            let mut list = self.pool.lock();
            let mut closing = Vec::new();
            list.retain(|entry| {
                if entry.streams.load(Ordering::Acquire) == 0 {
                    entry.removed.store(true, Ordering::Release);
                    closing.push(entry.clone());
                    false
                } else {
                    true
                }
            });
            closing
        };
        for s in idle {
            s.session.close();
        }
    }

    pub fn set_keep_idle_connections(&self, keep: bool) {
        self.close_idle.store(!keep, Ordering::Release);
        if !keep {
            self.close_idle_connections();
        }
    }

    pub fn close(&self) {
        self.reset();
    }
}

#[async_trait]
impl Dialer for Client {
    async fn dial_stream(
        &self,
        cancel: &CancelToken,
        destination: &Socksaddr,
    ) -> io::Result<BoxStream> {
        self.dial_mux_stream(cancel, destination, false).await
    }

    async fn listen_packet(
        &self,
        cancel: &CancelToken,
        destination: &Socksaddr,
    ) -> io::Result<ArcPacketConn> {
        let (raw, on_drop) = self.open_raw_stream(cancel, false).await?;
        Ok(Arc::new(MuxClientPacketConn::new(
            raw,
            destination.clone(),
            true,
            Some(on_drop),
        )))
    }
}
