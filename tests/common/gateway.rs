//! A stand-in for the cache's WebSocket gateway, whose connections the test controls.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone)]
pub struct Gateway {
    pub url: String,
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    refusing: bool,
    /// The request path and outgoing messages of each open connection.
    connections: Vec<(String, mpsc::UnboundedSender<String>)>,
}

impl Gateway {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let gateway = Gateway {
            url,
            state: Arc::default(),
        };
        let server = gateway.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                if !server.state.lock().unwrap().refusing {
                    tokio::spawn(server.clone().serve(stream));
                }
            }
        });
        gateway
    }

    async fn serve(self, stream: tokio::net::TcpStream) {
        let mut path = String::new();
        #[allow(clippy::result_large_err)]
        let on_request = |request: &Request, response: Response| {
            path = request.uri().to_string();
            Ok(response)
        };
        let Ok(mut socket) = tokio_tungstenite::accept_hdr_async(stream, on_request).await else {
            return;
        };
        let ack = r#"{"type":"subscribed","cacheIds":[],"requestId":"sub"}"#;
        socket.send(Message::text(ack)).await.unwrap();
        let (sender, mut outgoing) = mpsc::unbounded_channel();
        self.state
            .lock()
            .unwrap()
            .connections
            .push((path.clone(), sender.clone()));
        loop {
            tokio::select! {
                message = outgoing.recv() => match message {
                    Some(m) => if socket.send(Message::text(m)).await.is_err() { break },
                    None => break,
                },
                received = socket.next() => if !matches!(received, Some(Ok(_))) { break },
            }
            // Only our own sender is left once `drop_connections` has forgotten this one.
            if sender.strong_count() == 1 {
                break;
            }
        }
        self.state
            .lock()
            .unwrap()
            .connections
            .retain(|(_, s)| !s.same_channel(&sender));
    }

    /// The paths of the open connections, sorted.
    pub fn paths(&self) -> Vec<String> {
        let mut paths: Vec<_> = self
            .state
            .lock()
            .unwrap()
            .connections
            .iter()
            .map(|c| c.0.clone())
            .collect();
        paths.sort();
        paths
    }

    pub async fn wait_for_connections(&self, count: usize) {
        super::eventually(|| async { self.paths().len() == count }).await;
    }

    /// Send an update to the subscribers of `cache_id`.
    pub fn send(&self, cache_id: &str, event_type: &str, key: Option<&str>, value: serde_json::Value) {
        let update = serde_json::json!({
            "cacheId": cache_id, "eventType": event_type, "itemKey": key, "itemValue": value, "requestId": "req"
        });
        let suffix = format!("/{cache_id}");
        let state = self.state.lock().unwrap();
        let subscribers: Vec<_> = state
            .connections
            .iter()
            .filter(|(p, _)| p.ends_with(&suffix))
            .collect();
        assert!(!subscribers.is_empty(), "nothing is subscribed to {cache_id}");
        for (_, sender) in subscribers {
            sender.send(update.to_string()).unwrap();
        }
    }

    pub fn put(&self, cache_id: &str, key: &str, value: &str) {
        self.send(cache_id, "ADD_ITEM", Some(key), value.into());
    }

    /// Cut every connection and refuse new ones until [`Self::accept`].
    pub async fn go_down(&self) {
        let dropped = {
            let mut state = self.state.lock().unwrap();
            state.refusing = true;
            std::mem::take(&mut state.connections)
        };
        for (_, sender) in dropped {
            // Wakes the connection, which sees that it has been forgotten.
            let _ = sender.send(String::from("{}"));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    pub fn accept(&self) {
        self.state.lock().unwrap().refusing = false;
    }
}
