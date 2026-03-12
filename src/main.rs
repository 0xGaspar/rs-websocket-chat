mod client;
mod frame;

use client::WebSocketClient;
use std::collections::HashMap;
use std::io;
use mio::{Events, Interest, Poll, Token};
use mio::net::{TcpListener};

const SERVER: Token = Token(0);

fn main() -> io::Result<()> {
    let port: u16 = 10000;

    // Create the poll instance - This opens the epoll/kqueue (kernel event notifier(?)) file descriptor
    let mut poll = Poll::new()?;
    let mut events = Events::with_capacity(1024);       // A reusable buffer for events. 1024 is a reasonable starting capacity

    // Bind the TCP listener.
    let addr = format!("127.0.0.1:{port}").parse().unwrap();
    let mut server = TcpListener::bind(addr)?;

    // Register the server socket with the poll instance.
    // Token(0) is our label for the server socket.
    // Interest::READABLE means: wake up when a new connection is ready to accept.
    poll.registry()
        .register(&mut server, SERVER, Interest::READABLE)?;

    // Map from Token -> WebSocketClient
    let mut clients: HashMap<Token, WebSocketClient> = HashMap::new();
    let mut next_id: usize = 1;

    // Collect between event processing and the broadcast phase.
    let mut to_broadcast: Vec<(Token, Vec<u8>)> = Vec::new();
    let mut to_remove: Vec<Token> = Vec::new();

    println!("Listening on {addr}");
    // Event loop
    loop {
        // Block util at least one socket is ready. 'None' = no timeout.
        poll.poll(&mut events, None)?;

        for event in events.iter() {
            match event.token() {
                SERVER => loop {
                    match server.accept() {
                        Ok((mut socket, peer_addr)) => {
                            println!("New connection from {peer_addr}");

                            let token = Token(next_id);
                            next_id += 1;

                            // Register the client socket so we're notified when it has data to read.
                            poll.registry().register(
                                &mut socket, 
                                token, 
                                Interest::READABLE,
                            )?;

                            clients.insert(token, WebSocketClient::new(socket));
                        }
                        Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,   // No more connections waiting - Stop the inner loop.
                        Err(e) => return Err(e), // Other errors
                    }
                },
                token => {
                    // Detect hangup / error before attempting reads or writes.
                    if event.is_read_closed() || event.is_error() {
                        to_remove.push(token);
                        continue;
                    }

                    if let Some(client) = clients.get_mut(&token) {
                        if event.is_readable() {
                            match client.read() {
                                Some(payload) if payload.is_empty() => {
                                    // ConnectionClose frame - schedule removal.
                                    to_remove.push(token);
                                },
                                Some(payload) => {
                                    to_broadcast.push((token, payload));
                                },
                                None => {}
                            }
                        }

                        if event.is_writable() {
                            client.flush();
                        }

                        // Reregister with the (possibly updated) interest set.
                        let interest = client.interest;
                        poll.registry().reregister(&mut client.socket, token, interest)?;
                    }
                }
            }
        }

        // ---------------------------------------------------------------
        // Broadcast: send each message to all clients except the sender.
        // ---------------------------------------------------------------
        for (sender_token, payload) in to_broadcast.drain(..) {
            let text = String::from_utf8_lossy(&payload);
            println!("Message from {:?}: {text}", sender_token);

            // collect tokens first to avoid a double-borrow of `clients`.
            let all_tokens: Vec<Token> = clients.keys().copied().collect();

            for tok in all_tokens {
                if tok == sender_token || to_remove.contains(&tok) {
                    continue;
                }

                if let Some(client) = clients.get_mut(&tok) {
                    client.send_message(&payload);
                    let interest = client.interest;
                    poll.registry().reregister(&mut client.socket, tok, interest)?;
                }
            }
        }

        // ---------------------------------------------------------------
        // Remove disconnected clients.
        // ---------------------------------------------------------------
        for tok in to_remove.drain(..) {
            if let Some(mut client) = clients.remove(&tok) {
                println!("Client {:?} disconnected", tok);
                let _ = poll.registry().deregister(&mut client.socket);
            }
        }
    }
}

