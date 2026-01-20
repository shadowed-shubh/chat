use std::collections::HashMap;
use std::io::Read;
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::{result, thread};

type Result<T> = result::Result<T, ()>;

enum Msgs {
    ClientConnected(Arc<TcpStream>),
    ClientDisconnected(Arc<TcpStream>),
    NewMsgs(Vec<u8>),
}

struct Client {
    conn: Arc<TcpStream>,
}

fn server(msgs: Receiver<Msgs>) -> Result<()> {
    let mut clients = HashMap::new();
    loop {
        let mssg = msgs.recv().expect("server recvier not hung up");
        match mssg {
            Msgs::ClientConnected(author) => {
                let addr = author.peer_addr().expect("Todo get addre");
                clients.insert(
                    addr.clone(),
                    Client {
                        conn: author.clone(),
                    },
                );
            }
            Msgs::ClientDisconnected(author) => {
                let addr = author.peer_addr().expect("Todo get addre");
                clients.remove(&addr);
            }

            Msgs::NewMsgs(_bytes) => todo!(),
        }
    }
}

fn client(stream: Arc<TcpStream>, msgs: Sender<Msgs>) -> Result<()> {
    msgs.send(Msgs::ClientConnected(stream.clone()))
        .map_err(|err| eprintln!("ERROR: server thread inturpt: {err}"))?;
    let mut buf = Vec::new();
    buf.resize(64, 0);
    loop {
        let n = stream.as_ref().read(&mut buf).map_err(|err| {
            eprintln!("ERROR: could not read msgs from client: {err}");
            let _ = msgs.send(Msgs::ClientDisconnected(stream.clone()));
        })?;
        Msgs::NewMsgs(buf[0..n].to_vec());
    }
}
fn main() -> Result<()> {
    let add = "127.0.0.1:6969";
    let listener = TcpListener::bind("127.0.0.1:6969")
        .map_err(|err| eprintln!("could not connect to {add}:{err}"))?;
    println!("listing");
    let (msg_sender, msg_receiver) = channel();
    thread::spawn(|| server(msg_receiver));

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let msg_sender = msg_sender.clone();
                let stream = Arc::new(stream);
                thread::spawn(|| client(stream, msg_sender));
            }
            Err(err) => {
                eprintln!("error: couldnt acc conn : {err}");
            }
        }
    }
    Ok(())
}
