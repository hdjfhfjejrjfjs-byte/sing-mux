use std::io;
use std::sync::Arc;

use async_trait::async_trait;
use sing::logger::nop_logger;
use sing::{ArcPacketConn, BoxStream, CancelToken, Logger, Socksaddr};
use tokio::io::AsyncWriteExt;

use crate::conn::{MuxServerPacketConn, MuxServerStream};
use crate::padding::PaddingStream;
use crate::protocol::{
    BRUTAL_AVAILABLE, BRUTAL_EXCHANGE_DOMAIN, BrutalOptions, Request, StreamRequest,
    encode_brutal_response, read_brutal_request,
};
use crate::session::new_server_session;

/// Async inbound handler for demultiplexed TCP streams and UDP packet connections (`ServiceHandlerEx` parity).
#[async_trait]
pub trait MuxHandler: Send + Sync + 'static {
    async fn on_tcp_stream(
        &self,
        cancel: CancelToken,
        stream: MuxServerStream,
        source: Socksaddr,
        destination: Socksaddr,
    );

    async fn on_udp_packet_conn(
        &self,
        cancel: CancelToken,
        conn: ArcPacketConn,
        source: Socksaddr,
        destination: Socksaddr,
    );
}

pub struct ServiceOptions {
    pub logger: Option<Arc<dyn Logger>>,
    pub handler: Arc<dyn MuxHandler>,
    pub padding: bool,
    pub brutal: BrutalOptions,
    /// Allow TCP Brutal negotiation in cross-platform tests even when not on Linux (`debug.Enabled` parity).
    pub allow_brutal_fallback: bool,
}

pub struct Service {
    logger: Arc<dyn Logger>,
    handler: Arc<dyn MuxHandler>,
    padding: bool,
    brutal: BrutalOptions,
    allow_brutal_fallback: bool,
}

impl Service {
    pub fn new(options: ServiceOptions) -> io::Result<Arc<Self>> {
        if options.brutal.enabled && !BRUTAL_AVAILABLE && !options.allow_brutal_fallback {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "TCP Brutal is only supported on Linux",
            ));
        }
        Ok(Arc::new(Self {
            logger: options.logger.unwrap_or_else(nop_logger),
            handler: options.handler,
            padding: options.padding,
            brutal: options.brutal,
            allow_brutal_fallback: options.allow_brutal_fallback,
        }))
    }

    pub async fn new_connection(
        self: &Arc<Self>,
        cancel: CancelToken,
        mut conn: BoxStream,
        source: Socksaddr,
    ) -> io::Result<()> {
        let request = tokio::select! {
            _ = cancel.cancelled() => return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled")),
            r = Request::read_from(&mut conn) => r?,
        };

        let framed_conn: BoxStream = if request.padding {
            Box::new(PaddingStream::new(conn))
        } else if self.padding {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "non-padded connection rejected",
            ));
        } else {
            conn
        };

        let session = new_server_session(framed_conn, request.protocol).await?;
        loop {
            let accepted = tokio::select! {
                _ = cancel.cancelled() => break,
                res = session.accept_stream() => match res {
                    Ok(s) => s,
                    Err(_) => break,
                },
            };

            let srv = Arc::clone(self);
            let stream_cancel = cancel.child();
            let peer_src = source.clone();
            tokio::spawn(async move {
                if let Err(e) = srv.handle_stream(stream_cancel, accepted, peer_src).await {
                    srv.logger
                        .debug(&format!("sing-mux stream terminated: {e}"));
                }
            });
        }

        session.close();
        Ok(())
    }

    async fn handle_stream(
        &self,
        cancel: CancelToken,
        mut stream: BoxStream,
        source: Socksaddr,
    ) -> io::Result<()> {
        let req = StreamRequest::read_from(&mut stream).await?;
        let destination = req.destination;

        if !req.is_udp {
            let mut srv_conn = MuxServerStream::new(stream);
            if destination.fqdn() == Some(BRUTAL_EXCHANGE_DOMAIN) {
                let client_recv_bps = read_brutal_request(&mut srv_conn).await?;
                if !self.brutal.enabled {
                    let wire =
                        encode_brutal_response(0, false, "brutal is not enabled by the server")?;
                    srv_conn.write_all(&wire).await?;
                    srv_conn.shutdown().await?;
                    return Ok(());
                }
                let _agreed_send = self.brutal.send_bps.min(client_recv_bps);
                if !BRUTAL_AVAILABLE && !self.allow_brutal_fallback {
                    let wire = encode_brutal_response(0, false, "enable TCP Brutal: unsupported")?;
                    srv_conn.write_all(&wire).await?;
                    srv_conn.shutdown().await?;
                    return Ok(());
                }
                let wire = encode_brutal_response(self.brutal.receive_bps, true, "")?;
                srv_conn.write_all(&wire).await?;
                srv_conn.shutdown().await?;
                return Ok(());
            }

            self.logger
                .info(&format!("inbound multiplex connection to {destination}"));
            self.handler
                .on_tcp_stream(cancel, srv_conn, source, destination)
                .await;
        } else {
            let pconn: ArcPacketConn = Arc::new(MuxServerPacketConn::new(
                stream,
                destination.clone(),
                req.packet_addr,
            ));
            self.logger.info(&format!(
                "inbound multiplex packet connection to {destination}"
            ));
            self.handler
                .on_udp_packet_conn(cancel, pconn, source, destination)
                .await;
        }
        Ok(())
    }
}
