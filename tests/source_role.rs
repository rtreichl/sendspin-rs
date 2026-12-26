// ABOUTME: The source role: a client that captures audio and sends it to the server.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::TestServer;
use sendspin::protocol::client_builder::ProtocolClientBuilder;
use sendspin::protocol::messages::{
    Activity, ClientHello, Message, Signal, SourceCommandType, SourceFormat, SourceState,
};
use sendspin::{MemoryStore, ProtocolClient};
use serde_json::{json, Value};
use tokio::io::DuplexStream;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::WebSocketStream;

const SOURCE: &str = "source@v1";

type Server = TestServer<DuplexStream>;
type Connecting = tokio::task::JoinHandle<Result<ProtocolClient, sendspin::error::Error>>;

async fn connect() -> (Server, ClientHello, Connecting) {
    let (client, server) = tokio::io::duplex(1 << 20);
    let builder = ProtocolClientBuilder::builder()
        .persistence(Arc::new(MemoryStore::new()))
        .unpaired_access(true)
        .name("Record player".into())
        .source(SourceState {
            signal: Signal::Absent,
            supported_commands: None,
            name: Some("Line".into()),
        })
        .build();
    let client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
    let client = tokio::spawn(builder.accept(client));
    let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
    let (server, hello) = TestServer::handshake(server).await;
    (server, hello, client)
}

/// The next message that is not about the clock, which is answered. JSON becomes an object with
/// `type` and `payload`, binary messages are returned as they are.
async fn next(server: &mut Server) -> Result<Value, Vec<u8>> {
    // The clock never rests, so the limit is for the whole search.
    timeout(Duration::from_secs(5), async {
        loop {
            let message = server.recv_plaintext().await.expect("the client is gone");
            if message[0] != 0 {
                return Err(message);
            }
            match serde_json::from_slice(&message[1..]).unwrap() {
                Message::ClientTime(time) => server.answer_time(&time).await,
                _ => return Ok(serde_json::from_slice(&message[1..]).unwrap()),
            }
        }
    })
    .await
    .expect("no message from the client")
}

async fn command(server: &mut Server, source: Value) {
    let message = json!({"type": "server/command", "payload": {"source": source}});
    server
        .send_plaintext(&[b"\0", message.to_string().as_bytes()].concat())
        .await;
}

async fn received(messages: &mut UnboundedReceiver<Message>) -> Message {
    timeout(Duration::from_secs(5), messages.recv())
        .await
        .expect("nothing arrived")
        .expect("the connection ended")
}

#[tokio::test]
async fn the_first_state_waits_for_the_clock() {
    let (mut server, hello, _client) = connect().await;
    assert_eq!(hello.supported_roles, [SOURCE]);
    server.activate(vec![SOURCE.into()]).await;
    // Without an answer to its time requests the client must not report anything.
    let Some(Message::ClientTime(first)) = server.recv().await else {
        panic!("the clock comes first");
    };
    while let Ok(message) = timeout(Duration::from_millis(300), server.recv()).await {
        assert!(matches!(message, Some(Message::ClientTime(_))));
    }
    server.answer_time(&first).await;
    let state = next(&mut server).await.unwrap();
    assert_eq!(
        state,
        json!({"type": "client/state", "payload": {
            "available": true,
            "source": {"signal": "absent", "name": "Line"},
        }})
    );
}

#[tokio::test]
async fn the_state_is_sent_again_when_the_role_is_approved_later() {
    let (mut server, _, client) = connect().await;
    server.activate_with(vec![], vec![]).await;
    let state = next(&mut server).await.unwrap();
    assert_eq!(state["payload"], json!({"available": true}));
    let sender = client.await.unwrap().unwrap().split();
    // A change while the role is inactive is kept for later.
    sender
        .sender
        .set_source_signal(Signal::Present)
        .await
        .unwrap();
    let state = next(&mut server).await.unwrap();
    assert_eq!(state["payload"], json!({"available": true}));
    server.activate(vec![SOURCE.into()]).await;
    let state = next(&mut server).await.unwrap();
    assert_eq!(
        state["payload"]["source"],
        json!({"signal": "present", "name": "Line"})
    );
}

#[tokio::test]
async fn audio_is_sent_between_start_and_end() {
    let (mut server, _, client) = connect().await;
    server.activate(vec![SOURCE.into()]).await;
    next(&mut server).await.unwrap();
    let mut connection = client.await.unwrap().unwrap().split();
    command(&mut server, json!({"command": "start"})).await;
    let Message::ServerCommand(start) = received(&mut connection.messages).await else {
        panic!("expected the command");
    };
    assert_eq!(start.source.unwrap().command, SourceCommandType::Start);

    let format = SourceFormat {
        codec: "pcm".into(),
        channels: 2,
        sample_rate: 48_000,
        bit_depth: 16,
        codec_header: None,
    };
    let sender = &connection.sender;
    sender.start_source(format).await.unwrap();
    sender
        .send_source_audio(0x0102, &[7, 8, 9, 10])
        .await
        .unwrap();
    sender.end_source().await.unwrap();
    assert_eq!(
        next(&mut server).await.unwrap(),
        json!({"type": "client-stream/start", "payload": {"source": {
            "codec": "pcm", "channels": 2, "sample_rate": 48000, "bit_depth": 16,
        }}})
    );
    assert_eq!(
        next(&mut server).await.unwrap_err(),
        [12, 0, 0, 0, 0, 0, 0, 1, 2, 7, 8, 9, 10]
    );
    assert_eq!(
        next(&mut server).await.unwrap(),
        json!({"type": "client-stream/end", "payload": {"roles": ["source"]}})
    );

    command(
        &mut server,
        json!({"command": "stop", "unsupported_format": true}),
    )
    .await;
    let Message::ServerCommand(stop) = received(&mut connection.messages).await else {
        panic!("expected the command");
    };
    let stop = stop.source.unwrap();
    assert_eq!(stop.command, SourceCommandType::Stop);
    assert_eq!(stop.unsupported_format, Some(true));
}

/// The specification wants `start` ignored in all these cases.
#[tokio::test]
async fn a_start_at_the_wrong_time_does_not_arrive() {
    let (mut server, _, client) = connect().await;
    server.activate(vec![SOURCE.into()]).await;
    next(&mut server).await.unwrap();
    let mut connection = client.await.unwrap().unwrap().split();
    let messages = &mut connection.messages;

    async fn only_stop_arrives(server: &mut Server, messages: &mut UnboundedReceiver<Message>) {
        command(server, json!({"command": "stop"})).await;
        loop {
            match received(messages).await {
                Message::ServerActivate(_) => {}
                Message::ServerCommand(command) => match command.source {
                    None => {}
                    Some(source) => {
                        assert_eq!(source.command, SourceCommandType::Stop);
                        return;
                    }
                },
                other => panic!("unexpected {other:?}"),
            }
        }
    }
    let start = || json!({"command": "start"});
    // Without the playback activity.
    server.activate_with(vec![], vec![SOURCE.into()]).await;
    command(&mut server, start()).await;
    only_stop_arrives(&mut server, messages).await;
    // While unavailable.
    server
        .activate_with(vec![Activity::Playback], vec![SOURCE.into()])
        .await;
    connection.sender.enter_external_source().await.unwrap();
    assert_eq!(
        next(&mut server).await.unwrap()["payload"]["available"],
        false
    );
    command(&mut server, start()).await;
    only_stop_arrives(&mut server, messages).await;
    // Without the role.
    connection.sender.exit_external_source(None).await.unwrap();
    server.activate(vec![]).await;
    command(&mut server, start()).await;
    server.activate(vec![SOURCE.into()]).await;
    only_stop_arrives(&mut server, messages).await;
}

/// Audio can still be on its way when the server takes the permission away.
#[tokio::test]
async fn audio_without_permission_is_dropped() {
    let (mut server, _, client) = connect().await;
    server.activate(vec![SOURCE.into()]).await;
    next(&mut server).await.unwrap();
    let mut connection = client.await.unwrap().unwrap().split();
    for (activities, roles, sample) in [
        (vec![Activity::Playback], vec![], 1),
        (vec![], vec![SOURCE.into()], 2),
        (vec![Activity::Playback], vec![SOURCE.into()], 3),
    ] {
        server.activate_with(activities, roles).await;
        while !matches!(
            received(&mut connection.messages).await,
            Message::ServerActivate(_)
        ) {}
        let sent = connection.sender.send_source_audio(0, &[sample]).await;
        sent.unwrap();
    }
    loop {
        if let Err(binary) = next(&mut server).await {
            assert_eq!(binary[9..], [3]);
            return;
        }
    }
}
