use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use rand::Rng;
use sing::metadata::SOCKSADDR_SERIALIZER;
use sing::varbin::{read_varbin_string, write_varbin_string};
use sing::{AsyncStream, Socksaddr};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};

pub const VERSION_0: u8 = 0;
pub const VERSION_1: u8 = 1;

pub const TCP_TIMEOUT: Duration = Duration::from_secs(5);

pub const FLAG_UDP: u16 = 1;
pub const FLAG_ADDR: u16 = 2;

pub const STATUS_SUCCESS: u8 = 0;
pub const STATUS_ERROR: u8 = 1;

pub const BRUTAL_EXCHANGE_DOMAIN: &str = "_BrutalBwExchange";
pub const BRUTAL_MIN_SPEED_BPS: u64 = 65536;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum MuxProtocol {
    Smux = 0,
    Yamux = 1,
    H2Mux = 2,
    Rmux = 3,
}

impl MuxProtocol {
    pub fn parse(name: &str) -> io::Result<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "" | "h2mux" => Ok(Self::H2Mux),
            "smux" => Ok(Self::Smux),
            "yamux" => Ok(Self::Yamux),
            "rmux" => Ok(Self::Rmux),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unknown protocol: {other}"),
            )),
        }
    }

    pub fn from_byte(raw: u8) -> io::Result<Self> {
        match raw {
            0 => Ok(Self::Smux),
            1 => Ok(Self::Yamux),
            2 => Ok(Self::H2Mux),
            3 => Ok(Self::Rmux),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected mux protocol byte: {other}"),
            )),
        }
    }

    pub const fn supports_half_close(self) -> bool {
        matches!(self, Self::Yamux | Self::H2Mux | Self::Rmux)
    }
}

#[inline]
pub fn mux_destination() -> Socksaddr {
    Socksaddr::from_host_port("sp.mux.sing-box.arpa", 444)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Request {
    pub version: u8,
    pub protocol: MuxProtocol,
    pub padding: bool,
}

impl Request {
    pub fn encode(&self, payload: &[u8]) -> Vec<u8> {
        let mut padding_len = 0usize;
        let mut header_len = 2usize;
        if self.version == VERSION_1 {
            header_len += 1;
            if self.padding {
                header_len += 2;
                padding_len = rand::thread_rng().gen_range(256..768);
                header_len += padding_len;
            }
        }
        let mut out = Vec::with_capacity(header_len + payload.len());
        out.push(self.version);
        out.push(self.protocol as u8);
        if self.version == VERSION_1 {
            out.push(u8::from(self.padding));
            if self.padding {
                out.extend_from_slice(&(padding_len as u16).to_be_bytes());
                out.resize(out.len() + padding_len, 0);
            }
        }
        out.extend_from_slice(payload);
        out
    }

    pub async fn read_from<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<Self> {
        let version = reader.read_u8().await?;
        if version > VERSION_1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unsupported mux version: {version}"),
            ));
        }
        let protocol = MuxProtocol::from_byte(reader.read_u8().await?)?;
        let mut padding = false;
        if version == VERSION_1 {
            padding = reader.read_u8().await? != 0;
            if padding {
                let pad_len = reader.read_u16().await? as usize;
                if pad_len > 0 {
                    let mut discard = vec![0u8; pad_len];
                    reader.read_exact(&mut discard).await?;
                }
            }
        }
        Ok(Self {
            version,
            protocol,
            padding,
        })
    }
}

/// Lazy stream wrapper prepending the outer `sing-mux` session [`Request`] on the first write.
pub struct ProtocolStream<S> {
    inner: S,
    pending_header: Option<Request>,
    write_buf: Vec<u8>,
    write_pos: usize,
}

impl<S> ProtocolStream<S> {
    pub fn new(inner: S, request: Request) -> Self {
        Self {
            inner,
            pending_header: Some(request),
            write_buf: Vec::new(),
            write_pos: 0,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for ProtocolStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for ProtocolStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        while this.write_pos < this.write_buf.len() {
            match Pin::new(&mut this.inner).poll_write(cx, &this.write_buf[this.write_pos..]) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "mux protocol stream write zero",
                    )));
                }
                Poll::Ready(Ok(n)) => this.write_pos += n,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        this.write_buf.clear();
        this.write_pos = 0;

        if let Some(req) = this.pending_header.take() {
            let framed = req.encode(data);
            match Pin::new(&mut this.inner).poll_write(cx, &framed) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "mux protocol header write zero",
                    )));
                }
                Poll::Ready(Ok(n)) if n >= framed.len() => return Poll::Ready(Ok(data.len())),
                Poll::Ready(Ok(n)) => {
                    this.write_buf = framed;
                    this.write_pos = n;
                    return Poll::Ready(Ok(data.len()));
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => {
                    this.pending_header = Some(req);
                    return Poll::Pending;
                }
            }
        }

        Pin::new(&mut this.inner).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        while this.write_pos < this.write_buf.len() {
            match Pin::new(&mut this.inner).poll_write(cx, &this.write_buf[this.write_pos..]) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "mux protocol flush write zero",
                    )));
                }
                Poll::Ready(Ok(n)) => this.write_pos += n,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        this.write_buf.clear();
        this.write_pos = 0;
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.as_mut().poll_flush(cx) {
            Poll::Ready(Ok(())) => Pin::new(&mut self.inner).poll_shutdown(cx),
            other => other,
        }
    }
}

impl<S: AsyncStream> AsyncStream for ProtocolStream<S> {
    fn local_addr(&self) -> io::Result<Socksaddr> {
        self.inner.local_addr()
    }

    fn remote_addr(&self) -> io::Result<Socksaddr> {
        self.inner.remote_addr()
    }

    fn need_handshake_for_write(&self) -> bool {
        self.pending_header.is_some()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamRequest {
    pub is_udp: bool,
    pub destination: Socksaddr,
    pub packet_addr: bool,
}

impl StreamRequest {
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        let mut dest = self.destination.clone();
        let mut flags = 0u16;
        if self.is_udp {
            flags |= FLAG_UDP;
        }
        if self.packet_addr {
            flags |= FLAG_ADDR;
            if !dest.is_valid() {
                dest = mux_destination();
            }
        }
        let mut out = Vec::with_capacity(2 + SOCKSADDR_SERIALIZER.addr_port_len(&dest));
        out.extend_from_slice(&flags.to_be_bytes());
        SOCKSADDR_SERIALIZER.write_addr_port(&mut out, &dest)?;
        Ok(out)
    }

    pub async fn read_from<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<Self> {
        let flags = reader.read_u16().await?;
        let destination = SOCKSADDR_SERIALIZER.read_addr_port_async(reader).await?;
        let is_udp = (flags & FLAG_UDP) != 0;
        let packet_addr = is_udp && (flags & FLAG_ADDR) != 0;
        Ok(Self {
            is_udp,
            destination,
            packet_addr,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamResponse {
    pub status: u8,
    pub message: String,
}

impl StreamResponse {
    pub fn encode_error(message: &str) -> io::Result<Vec<u8>> {
        let mut out = Vec::with_capacity(1 + 4 + message.len());
        out.push(STATUS_ERROR);
        write_varbin_string(&mut out, message)?;
        Ok(out)
    }

    pub async fn read_from<R: AsyncRead + Unpin>(reader: &mut R) -> io::Result<Self> {
        let status = reader.read_u8().await?;
        if status == STATUS_ERROR {
            let msg = read_varbin_string_async(reader).await?;
            Ok(Self {
                status,
                message: msg,
            })
        } else {
            Ok(Self {
                status,
                message: String::new(),
            })
        }
    }
}

pub async fn read_varbin_string_async<R: AsyncRead + Unpin + ?Sized>(
    reader: &mut R,
) -> io::Result<String> {
    let mut var_bytes = Vec::with_capacity(10);
    for i in 0..10usize {
        let b = reader.read_u8().await?;
        var_bytes.push(b);
        if b < 0x80 {
            if i == 9 && b > 1 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "uvarint overflow",
                ));
            }
            break;
        }
        if i == 9 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "uvarint overflow",
            ));
        }
    }
    let len = sing::varbin::read_uvarint(&mut var_bytes.as_slice())?;
    if len > (1 << 20) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("mux error message too long: {len}"),
        ));
    }
    let mut raw = vec![0u8; len as usize];
    if len > 0 {
        reader.read_exact(&mut raw).await?;
    }
    let mut full = var_bytes;
    full.extend_from_slice(&raw);
    read_varbin_string(&mut full.as_slice())
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BrutalOptions {
    pub enabled: bool,
    pub send_bps: u64,
    pub receive_bps: u64,
}

pub fn encode_brutal_request(receive_bps: u64) -> [u8; 8] {
    receive_bps.to_be_bytes()
}

pub async fn read_brutal_request<R: AsyncRead + Unpin + ?Sized>(reader: &mut R) -> io::Result<u64> {
    reader.read_u64().await
}

pub fn encode_brutal_response(receive_bps: u64, ok: bool, message: &str) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(16 + message.len());
    out.push(u8::from(ok));
    if ok {
        out.extend_from_slice(&receive_bps.to_be_bytes());
    } else {
        write_varbin_string(&mut out, message)?;
    }
    Ok(out)
}

pub async fn read_brutal_response<R: AsyncRead + Unpin + ?Sized>(
    reader: &mut R,
) -> io::Result<u64> {
    let ok = reader.read_u8().await? != 0;
    if ok {
        reader.read_u64().await
    } else {
        let msg = read_varbin_string_async(reader).await?;
        Err(io::Error::other(format!("remote error: {msg}")))
    }
}

pub const BRUTAL_AVAILABLE: bool = cfg!(target_os = "linux");
