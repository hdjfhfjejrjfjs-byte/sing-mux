#![forbid(unsafe_code)]

pub mod client;
pub mod conn;
pub mod h2mux;
pub mod padding;
pub mod protocol;
pub mod server;
pub mod session;
pub mod smux;
pub mod yamux;

pub use client::{Client, Options};
pub use conn::{MuxClientPacketConn, MuxClientStream, MuxServerPacketConn, MuxServerStream};
pub use padding::{FIRST_PADDINGS, PaddingStream};
pub use protocol::{
    BRUTAL_AVAILABLE, BRUTAL_EXCHANGE_DOMAIN, BRUTAL_MIN_SPEED_BPS, BrutalOptions, MuxProtocol,
    ProtocolStream, Request, STATUS_ERROR, STATUS_SUCCESS, StreamRequest, StreamResponse,
    TCP_TIMEOUT, VERSION_0, VERSION_1, mux_destination,
};
pub use server::{MuxHandler, Service, ServiceOptions};
pub use session::MuxSession;
pub use smux::{SmuxConfig, SmuxSession, SmuxStream};
pub use yamux::{HIDDIFY_MAX_STREAM_WINDOW, INITIAL_STREAM_WINDOW, h_yamux_stream_window};
