use tokio::{
    net::{TcpListener, TcpStream},
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Mutex,
};
use std::{collections::HashMap, sync::Arc};
use uuid::Uuid;

type Rooms = Arc<Mutex<HashMap<String, Vec<TcpStream>>>>;

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("0.0.0.0:9000").await.unwrap();

    let rooms: Rooms = Arc::new(Mutex::new(HashMap::new()));

    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let rooms = rooms.clone();

        tokio::spawn(async move {
            handle_client(stream, rooms).await;
        });
    }
}

async fn handle_client(mut stream: TcpStream, rooms: Rooms) {
    let mut buf = [0u8; 1024];
    let n = stream.read(&mut buf).await.unwrap();
    let cmd = String::from_utf8_lossy(&buf[..n]).to_string();

    if cmd.starts_with("CREATE") {
        let room_id = Uuid::new_v4().to_string()[..6].to_string();

        {
            let mut rooms = rooms.lock().await;
            rooms.insert(room_id.clone(), vec![stream]);
        }

        let mut rooms = rooms.lock().await;
        if let Some(clients) = rooms.get_mut(&room_id) {
            let _ = send(&mut clients[0], &format!("ROOM {}\n", room_id)).await;
        }
		return;
    }

    if cmd.starts_with("JOIN") {
        let room_id = cmd.split_whitespace().nth(1).unwrap().to_string();

        let (a, b) = {
            let mut rooms = rooms.lock().await;
            if let Some(clients) = rooms.get_mut(&room_id) {
                if clients.len() == 1 {
                    clients.push(stream);
                    let a = clients.remove(0);
                    let b = clients.remove(0);
                    Some((a, b))
                } else {
                    None
                }
            } else {
                None
            }
        }
        .unwrap();

        let (mut ar, mut aw) = a.into_split();
        let (mut br, mut bw) = b.into_split();

        let _ = send(&mut aw, "READY\n").await;
        let _ = send(&mut bw, "READY\n").await;

        tokio::spawn(async move {
            tokio::io::copy(&mut ar, &mut bw).await.unwrap();
        });

        tokio::spawn(async move {
            tokio::io::copy(&mut br, &mut aw).await.unwrap();
        });
    
}

async fn send(
    stream: &mut (impl AsyncWriteExt + Unpin),
    msg: &str,
) -> tokio::io::Result<()> {
    stream.write_all(msg.as_bytes()).await
}
}
