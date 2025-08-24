use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::{
    Connector, connect_async_tls_with_config, tungstenite::Message,
    tungstenite::client::IntoClientRequest,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut request = "wss://api.hsx.vn/hub/mddsnotificationhub".into_client_request()?;

    let headers = request.headers_mut();
    headers.insert("Origin", "https://rtboard.hsx.vn".parse()?);

    // Connect to the WebSocket with TLS config
    let (ws_stream, response) = connect_async_tls_with_config(
        request,
        None,  // WebSocket config (None for default)
        false, // disable_nagle
        Some(Connector::NativeTls(native_tls::TlsConnector::new()?)), // TLS connector
    )
    .await?;
    println!("Connected! Response: {:?}", response);

    // Split the stream into sink and stream
    let (mut write, mut read) = ws_stream.split();

    // // Send SignalR handshake
    let handshake = r#"{"protocol":"json","version":1}"#;
    write
        .send(Message::Text(format!("{}\x1e", handshake).into()))
        .await?;

    // Spawn a task to handle incoming messages
    let read_task = tokio::spawn(async move {
        while let Some(msg) = read.next().await {
            if let Ok(Message::Text(text)) = msg {
                println!("Received text: {}", text);
            }
        }
    });

    // Keep the connection alive and optionally send messages
    tokio::select! {
        _ = read_task => {
            println!("Read task completed");
        }
    }

    Ok(())
}
