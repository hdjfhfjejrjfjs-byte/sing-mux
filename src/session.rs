use std::io;

use async_trait::async_trait;
use sing::BoxStream;

use crate::h2mux::{H2ClientSession, H2ServerSession};
use crate::protocol::MuxProtocol;
use crate::smux::SmuxSession;
use crate::yamux::YamuxSession;

#[async_trait]
pub trait MuxSession: Send + Sync + 'static {
    async fn open_stream(&self) -> io::Result<BoxStream>;
    async fn accept_stream(&self) -> io::Result<BoxStream>;
    fn num_streams(&self) -> usize;
    fn is_closed(&self) -> bool;
    fn can_take_new_request(&self) -> bool;
    fn close(&self);
}

pub async fn new_client_session(
    conn: BoxStream,
    protocol: MuxProtocol,
) -> io::Result<Box<dyn MuxSession>> {
    match protocol {
        MuxProtocol::Smux => Ok(Box::new(SmuxSession::new(conn, true, false))),
        MuxProtocol::Rmux => Ok(Box::new(SmuxSession::new(conn, true, true))),
        MuxProtocol::Yamux => Ok(Box::new(YamuxSession::new(conn, true))),
        MuxProtocol::H2Mux => Ok(Box::new(H2ClientSession::connect(conn).await?)),
    }
}

pub async fn new_server_session(
    conn: BoxStream,
    protocol: MuxProtocol,
) -> io::Result<Box<dyn MuxSession>> {
    match protocol {
        MuxProtocol::Smux => Ok(Box::new(SmuxSession::new(conn, false, false))),
        MuxProtocol::Rmux => Ok(Box::new(SmuxSession::new(conn, false, true))),
        MuxProtocol::Yamux => Ok(Box::new(YamuxSession::new(conn, false))),
        MuxProtocol::H2Mux => Ok(Box::new(H2ServerSession::serve(conn))),
    }
}
