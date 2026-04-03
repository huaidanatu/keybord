use futures_util::{SinkExt, StreamExt};
use rdev::{grab, Event, EventType, Key};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

/// 键盘输入事件（服务端 → 客户端）
#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(tag = "t", content = "d")]
enum InputEvent {
    KeyDown { key: String },
    KeyUp { key: String },
}

fn key_to_str(key: &Key) -> String {
    format!("{:?}", key)
}

#[tokio::main]
async fn main() {
    let addr: SocketAddr = "0.0.0.0:9000".parse().unwrap();
    let listener = TcpListener::bind(&addr).await.expect("无法绑定端口");
    println!("服务端已启动，监听 {}", addr);
    println!("⌨  初始状态：键盘归属 → 本机（移动鼠标即可切换）");

    // true = 键盘转发给客户端；false = 键盘留在本机
    let forward_to_client: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));

    // broadcast channel：rdev 线程 → 所有 WebSocket 连接
    let (tx, _) = broadcast::channel::<String>(256);

    // ---------- rdev 拦截线程（grab 可阻断事件，listen 不行）----------
    {
        let tx = tx.clone();
        let forward = forward_to_client.clone();

        std::thread::spawn(move || {
            grab(move |event: Event| {
                match &event.event_type {
                    // 本机鼠标移动 → 夺回键盘；鼠标事件本身始终放行
                    EventType::MouseMove { .. } => {
                        if forward.swap(false, Ordering::Relaxed) {
                            println!("🖱  本机鼠标移动 → ⌨  键盘归属：本机");
                        }
                        Some(event)
                    }

                    // 键盘按下
                    EventType::KeyPress(key) => {
                        if forward.load(Ordering::Relaxed) {
                            // 发给客户端
                            let ev = InputEvent::KeyDown { key: key_to_str(key) };
                            if let Ok(json) = serde_json::to_string(&ev) {
                                let _ = tx.send(json);
                            }
                            None // 吞掉：服务端本地不输入
                        } else {
                            Some(event) // 放行：服务端本地正常输入
                        }
                    }

                    // 键盘释放
                    EventType::KeyRelease(key) => {
                        if forward.load(Ordering::Relaxed) {
                            let ev = InputEvent::KeyUp { key: key_to_str(key) };
                            if let Ok(json) = serde_json::to_string(&ev) {
                                let _ = tx.send(json);
                            }
                            None // 吞掉
                        } else {
                            Some(event) // 放行
                        }
                    }

                    // 其他事件（鼠标点击等）始终放行
                    _ => Some(event),
                }
            })
            .expect("rdev grab 失败（Windows 可能需要管理员权限）");
        });
    }

    // ---------- 接受 WebSocket 连接 ----------
    while let Ok((stream, peer)) = listener.accept().await {
        println!("客户端连接：{}", peer);
        let rx = tx.subscribe();
        let forward = forward_to_client.clone();
        tokio::spawn(handle_connection(stream, rx, forward));
    }
}

async fn handle_connection(
    stream: TcpStream,
    mut rx: broadcast::Receiver<String>,
    forward_to_client: Arc<AtomicBool>,
) {
    let ws = match accept_async(stream).await {
        Ok(ws) => ws,
        Err(e) => {
            eprintln!("WebSocket 握手失败：{}", e);
            return;
        }
    };

    let (mut ws_tx, mut ws_rx) = ws.split();

    // 转发键盘事件给客户端（只在 forward=true 时真正发送）
    let forward = forward_to_client.clone();
    let forward_task = tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(json) => {
                    // forward 已经在 rdev 线程里检查过了，能进 channel 的都是要转发的
                    if ws_tx.send(Message::Text(json.into())).await.is_err() {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    eprintln!("警告：丢弃 {} 个事件（客户端处理过慢）", n);
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
        drop(forward);
    });

    // 读取客户端消息：收到 "Claim" 说明客户端鼠标移动了，把键盘控制权给它
    while let Some(msg) = ws_rx.next().await {
        match msg {
            Ok(Message::Text(text)) => {
                if text.trim() == "Claim" && !forward_to_client.load(Ordering::Relaxed) {
                    forward_to_client.store(true, Ordering::Relaxed);
                    println!("🖱  客户端鼠标移动 → ⌨  键盘归属：客户端");
                }
            }
            Ok(Message::Close(_)) | Err(_) => break,
            _ => {}
        }
    }

    forward_task.abort();
    // 客户端断开时，键盘归还本机
    forward_to_client.store(false, Ordering::Relaxed);
    println!("客户端已断开，⌨  键盘归属：本机");
}
