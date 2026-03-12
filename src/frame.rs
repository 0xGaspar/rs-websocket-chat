use std::io::{self, Read, Write};
use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum OpCode {
    TextFrame = 0x1,
    BinaryFrame = 0x2,
    ConnectionClose = 0x8,
    Ping = 0x9,
    Pong = 0xa,
}

impl OpCode {
    pub fn from(val: u8) -> Option<Self> {
        match val {
            0x1 => Some(OpCode::TextFrame),
            0x2 => Some(OpCode::BinaryFrame),
            0x8 => Some(OpCode::ConnectionClose),
            0x9 => Some(OpCode::Ping),
            0xa => Some(OpCode::Pong),
            _ => None,
        }
    }
}

pub struct WebSocketFrame {
    pub opcode: OpCode,
    pub payload: Vec<u8>,
    /// Whether this is the final fragment of a multi-frame message.
    /// Used for message reassembly; not needed in this basic implementation
    #[allow(dead_code)]
    pub is_fin: bool,
}

impl WebSocketFrame {
    /// Read one frame from `reader`.
    /// 
    /// Returns `Err(UnexpectedEof)` if `reader` runs out of data mid-frame -
    /// the caller should buffer more bytes and try again.
    pub fn read<R: Read>(reader: &mut R) -> io::Result<Self> {
        let byte0 = reader.read_u8()?;
        let byte1 = reader.read_u8()?;

        let is_fin = (byte0 & 0x80) != 0;
        let opcode_val = byte0 & 0x0f;
        let opcode = OpCode::from(opcode_val).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unknown WebSocket opcode: 0x{opcode_val:x}"),
            )
        })?;

        let is_masked = (byte1 & 0x80) != 0;
        let raw_len = byte1 & 0x7f;

        // Read the extended payload length.
        let payload_len: u64 = match raw_len {
            126 => reader.read_u16::<BigEndian>()? as u64,
            127 => reader.read_u64::<BigEndian>()?,
            n => n as u64,
        };

        let mask: Option<[u8; 4]> = if is_masked {
            let mut m = [0u8; 4];
            reader.read_exact(&mut m)?;
            Some(m)
        } else {
            None
        };

        // Read the payload.
        let mut payload = vec![0u8; payload_len as usize];
        reader.read_exact(&mut payload)?;

        // Unmask the payload if a mask was provided.
        if let Some(mask) = mask {
            for (i, byte) in payload.iter_mut().enumerate() {
                *byte ^= mask[i % 4];
            }
        }

        Ok(WebSocketFrame {
            opcode,
            payload,
            is_fin
        })
    }

    /// Write a frame to `writer`.
    /// 
    /// Server-to-client frames are never masked (RFC 6455 §5.1).
    pub fn write<W: Write>(writer: &mut W, opcode: OpCode, payload: &[u8]) -> io::Result<()> {
        // Byte 0: FIN bit set. no RSV bits, opcode in low nibble.
        writer.write_u8(0x80 | opcode as u8)?;

        // Byte 1 (and optional extended length): no MASK bit for server frames.
        let len = payload.len();
        if len < 126 {
            writer.write_u8(len as u8)?;
        } else if len < 65536 {
            writer.write_u8(126)?;
            writer.write_u16::<BigEndian>(len as u16)?;
        } else {
            writer.write_u8(127)?;
            writer.write_u64::<BigEndian>(len as u64)?;
        }

        // Payload - no masking.
        writer.write_all(payload)?;
        Ok(())
    }
}