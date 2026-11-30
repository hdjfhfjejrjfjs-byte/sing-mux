use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use sing::{
    ArcPacketConn, BoxStream, CancelToken, Dialer, PacketBuf, Socksaddr,
};
use sing_mux::{
    BrutalOptions, Client, MuxHandler, MuxServerStream, Options, Service, ServiceOptions,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct FixedTargetDialer {
    target: SocketAddr,
}

#[async_trait]
impl Dialer for FixedTargetDialer {
    async fn dial_stream(
        &self,
        _cancel: &CancelToken,
        _destination: &Socksaddr,
    ) -> io::Result<BoxStream> {
        let s = TcpStream::connect(self.target).await?;
        Ok(Box::new(s))
    }

    async fn listen_packet(
        &self,
        _cancel: &CancelToken,
        _destination: &Socksaddr,
    ) -> io::Result<ArcPacketConn> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "tcp only"))
    }
}

struct EchoMuxHandler;

#[async_trait]
impl MuxHandler for EchoMuxHandler {
    async fn on_tcp_stream(
        &self,
        _cancel: CancelToken,
        mut stream: MuxServerStream,
        _source: Socksaddr,
        destination: Socksaddr,
    ) {
        if destination.fqdn() == Some("deny.example") {
            let _ = stream
                .handshake_failure(&io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "blocked by policy",
                ))
                .await;
            return;
        }
        let mut buf = vec![0u8; 16384];
        while let Ok(n) = stream.read(&mut buf).await {
            if n == 0 {
                break;
            }
            if stream.write_all(&buf[..n]).await.is_err() {
                break;
            }
            let _ = stream.flush().await;
        }
        let _ = stream.shutdown().await;
    }

    async fn on_udp_packet_conn(
        &self,
        _cancel: CancelToken,
        conn: ArcPacketConn,
        _source: Socksaddr,
        _destination: Socksaddr,
    ) {
        loop {
            let mut pkt = PacketBuf::with_size(4096);
            let Ok(dst) = conn.read_packet(&mut pkt).await else {
                break;
            };
            let mut reply = b"udp-echo:".to_vec();
            reply.extend_from_slice(pkt.bytes());
            if conn.write_packet(PacketBuf::from(reply), &dst).await.is_err() {
                break;
            }
        }
    }
}

async fn start_mux_server(
    cancel: CancelToken,
    padding: bool,
    brutal: BrutalOptions,
) -> SocketAddr {
    let service = Service::new(ServiceOptions {
        logger: None,
        handler: Arc::new(EchoMuxHandler),
        padding,
        brutal,
        allow_brutal_fallback: true,
    })
    .unwrap();

    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = ln.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                res = ln.accept() => {
                    let Ok((tcp, peer)) = res else { break; };
                    let srv = service.clone();
                    let conn_cancel = cancel.child();
                    tokio::spawn(async move {
                        let _ = srv.new_connection(conn_cancel, Box::new(tcp), Socksaddr::from_socket_addr(peer)).await;
                    });
                }
            }
        }
    });
    addr
}

#[tokio::test]
async fn mux_all_protocols_padded_tcp_udp_and_errors() {
    for proto in ["smux", "yamux", "h2mux", "rmux"] {
        for padding in [false, true] {
            let cancel = CancelToken::new();
            let srv_addr = start_mux_server(cancel.clone(), padding, BrutalOptions::default()).await;

            let client = Client::new(Options {
                dialer: Some(Arc::new(FixedTargetDialer { target: srv_addr })),
                protocol: proto.to_string(),
                padding,
                max_connections: 1,
                min_streams: 4,
                ..Options::default()
            })
            .unwrap();

            // 1) TCP echo across > 20 writes (exercising both FIRST_PADDINGS=16 and pass-through 17+)
            let dst = Socksaddr::from_host_port("echo.example", 443);
            let mut stream = client.dial_stream(&cancel, &dst).await.unwrap();
            for i in 0..22u32 {
                let msg = format!("{proto}-pad-{padding}-msg-{i:02}-payload");
                stream.write_all(msg.as_bytes()).await.unwrap();
                stream.flush().await.unwrap();
                let mut got = vec![0u8; msg.len()];
                stream.read_exact(&mut got).await.unwrap();
                assert_eq!(got, msg.as_bytes());
            }
            stream.shutdown().await.unwrap();

            // 2) Remote handshake error propagation
            let deny_dst = Socksaddr::from_host_port("deny.example", 80);
            let mut deny_stream = client.dial_stream(&cancel, &deny_dst).await.unwrap();
            deny_stream.write_all(b"hi").await.unwrap();
            deny_stream.flush().await.unwrap();
            let mut tmp = [0u8; 8];
            let err = deny_stream
                .read(&mut tmp)
                .await
                .expect_err("expected remote policy error");
            assert!(err.to_string().contains("blocked by policy"));

            // 3) Multiplexed UDP PacketAddrConn (`listen_packet`)
            let pconn = client
                .listen_packet(&cancel, &Socksaddr::empty())
                .await
                .unwrap();
            let udp_target = Socksaddr::from_host_port("dns.example", 53);
            pconn
                .write_packet(PacketBuf::from(&b"ping-123"[..]), &udp_target)
                .await
                .unwrap();
            let mut u_resp = PacketBuf::with_size(512);
            let from = pconn.read_packet(&mut u_resp).await.unwrap();
            assert_eq!(from, udp_target);
            assert_eq!(u_resp.bytes(), b"udp-echo:ping-123");
            pconn.close().await.unwrap();

            client.close();
            cancel.cancel();
        }
    }
}

#[tokio::test]
async fn mux_brutal_exchange_and_non_padded_rejection() {
    let cancel = CancelToken::new();
    let srv_addr = start_mux_server(
        cancel.clone(),
        true,
        BrutalOptions {
            enabled: true,
            send_bps: 100_000_000,
            receive_bps: 80_000_000,
        },
    )
    .await;

    // Non-padded client rejected by padded server
    let unpadded_client = Client::new(Options {
        dialer: Some(Arc::new(FixedTargetDialer { target: srv_addr })),
        protocol: "yamux".to_string(),
        padding: false,
        ..Options::default()
    })
    .unwrap();
    let mut bad_s = unpadded_client
        .dial_stream(&cancel, &Socksaddr::from_host_port("echo.example", 80))
        .await
        .unwrap();
    let _ = bad_s.write_all(b"test").await;
    let _ = bad_s.flush().await;
    let mut rbuf = [0u8; 4];
    assert!(bad_s.read(&mut rbuf).await.is_err());

    // Padded + Brutal-enabled client succeeds
    let brutal_client = Client::new(Options {
        dialer: Some(Arc::new(FixedTargetDialer { target: srv_addr })),
        protocol: "yamux".to_string(),
        padding: true,
        brutal: BrutalOptions {
            enabled: true,
            send_bps: 50_000_000,
            receive_bps: 60_000_000,
        },
        ..Options::default()
    })
    .unwrap();
    let mut s = brutal_client
        .dial_stream(&cancel, &Socksaddr::from_host_port("echo.example", 80))
        .await
        .unwrap();
    s.write_all(b"brutal-ok").await.unwrap();
    s.flush().await.unwrap();
    let mut got = [0u8; 9];
    s.read_exact(&mut got).await.unwrap();
    assert_eq!(&got, b"brutal-ok");

    brutal_client.close();
    cancel.cancel();
}
