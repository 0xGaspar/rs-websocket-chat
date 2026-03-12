use std::io::{self, Read, Write};

use mio::{Interest, net::TcpStream};
use httparse;
use sha1::{Sha1, Digest};
use base64::{engine::general_purpose::STANDARD, Engine as _};

use crate::frame::{OpCode, WebSocketFrame};

pub enum ClientState {
    AwaitingHandshake,  // Reading the HTTP upgrade request
    Connected,          // WebSocket connection established
}

pub struct WebSocketClient {
    pub socket: TcpStream,
    state: ClientState,
    read_buf: Vec<u8>, // Accumulates incoming bytes across multiple reads.
    write_buf: Vec<u8>,
    pub interest: Interest, // What mio should notify us about
}

impl WebSocketClient {
    pub fn new(socket: TcpStream) -> Self {
        WebSocketClient {
            socket,
            state: ClientState::AwaitingHandshake,
            read_buf: Vec::new(),
            write_buf: Vec::new(),
            interest: Interest::READABLE
        }
    }

    pub fn handle_handshake(&mut self, buf: &[u8]) {
        // Provide storage for up to 32 headers. httparse fills these in.
        let mut headers = [httparse::EMPTY_HEADER; 32];
        let mut req = httparse::Request::new(&mut headers);

        match req.parse(buf) {
            Ok(httparse::Status::Complete(_)) => {
                // The request is fully parsed. Find the websocket key.
                let key = headers
                    .iter()
                    .find(|h| h.name.eq_ignore_ascii_case("Sec-WebSocket-Key"))
                    .map(|h| std::str::from_utf8(h.value).unwrap_or("").trim())
                    .unwrap_or("")
                    .to_string();

                let accept = gen_accept_key(&key);

                let response = format!(
                    "HTTP/1.1 101 Switching Protocols\r\n\
                    Upgrade: websocket\r\n\
                    Connection: Upgrade\r\n\
                    Sec-WebSocket-Accept: {accept}\r\n\r\n"
                );

                self.write_buf.extend_from_slice(response.as_bytes());
                self.state = ClientState::Connected;
                self.interest = Interest::READABLE | Interest::WRITABLE;
            }
            Ok(httparse::Status::Partial) => {
                // We don't have the full request yet. Put the bytes back and
                // wait for the next read event.
                self.read_buf = buf.to_vec();
            }
            Err(e) => {
                eprintln!("HTTP parse error: {e}");
            }
        }
    }

    /// Returns `Some(payload)` if a complete frame was parsed.
    /// Returns `Some(Vec![])` (empty) to signal a Connection Close Frame.
    /// Returns `None` if we need more data or there is nothing to process.
    pub fn read(&mut self) -> Option<Vec<u8>> {
        // Drain the socket into read_buf util WouldBlock.
        loop {
            let mut chunk = [0u8; 2048];
            match self.socket.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => self.read_buf.extend_from_slice(&chunk[..n]),
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    eprintln!("Read error: {e}");
                    break;
                }
            }
        }
        
        // Dispatch based on current state
        match &self.state {
            ClientState::AwaitingHandshake => {
                let buf = std::mem::take(&mut self.read_buf);
                self.handle_handshake(&buf);
                None
            },
            ClientState::Connected => self.try_read_frame(),
        }
    }

    fn try_read_frame(&mut self) -> Option<Vec<u8>> {
        // Need at least 2 bytes for the header.
        if self.read_buf.len() < 2 {
            return None;
        }

        // Wrap the buffer in a Cursor so we can use ReadBytesExt without consuming
        // the underlying Vec - if parsing fails (not enough data), we leave the buffer intact
        let mut cursor = std::io::Cursor::new(&self.read_buf);

        match WebSocketFrame::read(&mut cursor) {
            Ok(frame) => {
                // Consume only the bytes we actually read.
                let consumed = cursor.position() as usize;
                self.read_buf.drain(..consumed);

                match frame.opcode {
                    OpCode::TextFrame | OpCode::BinaryFrame => Some(frame.payload),
                    OpCode::ConnectionClose => Some(vec![]), // Empty = close signal
                    OpCode::Ping => {
                        // Respond with a Pong carrying the same payload.
                        self.enqueue_frame(OpCode::Pong, &frame.payload);
                        None
                    }
                    OpCode::Pong => None, // Ignore
                }
            }
            Err(ref e) if e.kind() == io::ErrorKind::UnexpectedEof => None, // Not enough data buffered yet - wait for the next read event.
            Err(e) => {
                eprintln!("Frame parse error: {e}");
                None
            }
        }
    }

    /// Queue a WebSocket frame for sending.
    fn enqueue_frame(&mut self, opcode: OpCode, payload: &[u8]) {
        let mut buf = Vec::new();
        if WebSocketFrame::write(&mut buf, opcode, payload).is_ok() {
            self.write_buf.extend_from_slice(&buf);
            // We now have data to send, so also listen for WRITABLE events.
            self.interest = Interest::READABLE | Interest::WRITABLE;
        }
    }

    /// Public helper called by the broadcaster to queue a text message.
    pub fn send_message(&mut self, payload: &[u8]) {
        self.enqueue_frame(OpCode::TextFrame, payload);
    }

    /// Flush as much of write_buf as possible.
    /// Returns true if the buffer is now empty.
    pub fn flush(&mut self) -> bool {
        loop {
            if self.write_buf.is_empty() {
                // Nothing left to send - stop listening for WRITABLE events.
                self.interest = Interest::READABLE;
                return true;
            }

            match self.socket.write(&self.write_buf) {
                Ok(n) => {
                    self.write_buf.drain(..n);
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => return false,
                Err(e) => {
                    eprintln!("Write error: {e}");
                    return false;
                }
            }
        }
    }
}

fn gen_accept_key(client_key: &str) -> String {
    let mut hasher = Sha1::new();
    hasher.update(format!("{}258EAFA5-E914-47DA-95CA-C5AB0DC85B11", client_key));
    STANDARD.encode(hasher.finalize())
}