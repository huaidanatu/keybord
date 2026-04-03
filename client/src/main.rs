use futures_util::{SinkExt, StreamExt};
use rdev::{listen, simulate, EventType, Key, SimulateError};
use serde::{Deserialize, Serialize};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

/// 键盘输入事件（服务端 → 客户端）
#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(tag = "t", content = "d")]
enum InputEvent {
    KeyDown { key: String },
    KeyUp { key: String },
}

/// 将 Debug 字符串还原为 rdev::Key（覆盖全部变体）
fn str_to_key(s: &str) -> Key {
    match s {
        "Alt"           => Key::Alt,
        "AltGr"         => Key::AltGr,
        "Backspace"     => Key::Backspace,
        "CapsLock"      => Key::CapsLock,
        "ControlLeft"   => Key::ControlLeft,
        "ControlRight"  => Key::ControlRight,
        "Delete"        => Key::Delete,
        "DownArrow"     => Key::DownArrow,
        "End"           => Key::End,
        "Escape"        => Key::Escape,
        "F1"            => Key::F1,
        "F2"            => Key::F2,
        "F3"            => Key::F3,
        "F4"            => Key::F4,
        "F5"            => Key::F5,
        "F6"            => Key::F6,
        "F7"            => Key::F7,
        "F8"            => Key::F8,
        "F9"            => Key::F9,
        "F10"           => Key::F10,
        "F11"           => Key::F11,
        "F12"           => Key::F12,
        "Home"          => Key::Home,
        "LeftArrow"     => Key::LeftArrow,
        "MetaLeft"      => Key::MetaLeft,
        "MetaRight"     => Key::MetaRight,
        "PageDown"      => Key::PageDown,
        "PageUp"        => Key::PageUp,
        "Return"        => Key::Return,
        "RightArrow"    => Key::RightArrow,
        "ShiftLeft"     => Key::ShiftLeft,
        "ShiftRight"    => Key::ShiftRight,
        "Space"         => Key::Space,
        "Tab"           => Key::Tab,
        "UpArrow"       => Key::UpArrow,
        "PrintScreen"   => Key::PrintScreen,
        "ScrollLock"    => Key::ScrollLock,
        "Pause"         => Key::Pause,
        "NumLock"       => Key::NumLock,
        "BackQuote"     => Key::BackQuote,
        "Num1"          => Key::Num1,
        "Num2"          => Key::Num2,
        "Num3"          => Key::Num3,
        "Num4"          => Key::Num4,
        "Num5"          => Key::Num5,
        "Num6"          => Key::Num6,
        "Num7"          => Key::Num7,
        "Num8"          => Key::Num8,
        "Num9"          => Key::Num9,
        "Num0"          => Key::Num0,
        "Minus"         => Key::Minus,
        "Equal"         => Key::Equal,
        "KeyQ"          => Key::KeyQ,
        "KeyW"          => Key::KeyW,
        "KeyE"          => Key::KeyE,
        "KeyR"          => Key::KeyR,
        "KeyT"          => Key::KeyT,
        "KeyY"          => Key::KeyY,
        "KeyU"          => Key::KeyU,
        "KeyI"          => Key::KeyI,
        "KeyO"          => Key::KeyO,
        "KeyP"          => Key::KeyP,
        "LeftBracket"   => Key::LeftBracket,
        "RightBracket"  => Key::RightBracket,
        "KeyA"          => Key::KeyA,
        "KeyS"          => Key::KeyS,
        "KeyD"          => Key::KeyD,
        "KeyF"          => Key::KeyF,
        "KeyG"          => Key::KeyG,
        "KeyH"          => Key::KeyH,
        "KeyJ"          => Key::KeyJ,
        "KeyK"          => Key::KeyK,
        "KeyL"          => Key::KeyL,
        "SemiColon"     => Key::SemiColon,
        "Quote"         => Key::Quote,
        "BackSlash"     => Key::BackSlash,
        "IntlBackslash" => Key::IntlBackslash,
        "KeyZ"          => Key::KeyZ,
        "KeyX"          => Key::KeyX,
        "KeyC"          => Key::KeyC,
        "KeyV"          => Key::KeyV,
        "KeyB"          => Key::KeyB,
        "KeyN"          => Key::KeyN,
        "KeyM"          => Key::KeyM,
        "Comma"         => Key::Comma,
        "Dot"           => Key::Dot,
        "Slash"         => Key::Slash,
        "Insert"        => Key::Insert,
        "KpReturn"      => Key::KpReturn,
        "KpMinus"       => Key::KpMinus,
        "KpPlus"        => Key::KpPlus,
        "KpMultiply"    => Key::KpMultiply,
        "KpDivide"      => Key::KpDivide,
        "Kp0"           => Key::Kp0,
        "Kp1"           => Key::Kp1,
        "Kp2"           => Key::Kp2,
        "Kp3"           => Key::Kp3,
        "Kp4"           => Key::Kp4,
        "Kp5"           => Key::Kp5,
        "Kp6"           => Key::Kp6,
        "Kp7"           => Key::Kp7,
        "Kp8"           => Key::Kp8,
        "Kp9"           => Key::Kp9,
        "KpDelete"      => Key::KpDelete,
        "Function"      => Key::Function,
        other => {
            // 处理 Unknown(n) 格式
            if let Some(inner) = other.strip_prefix("Unknown(").and_then(|s| s.strip_suffix(')')) {
                if let Ok(n) = inner.parse::<u32>() {
                    return Key::Unknown(n);
                }
            }
            eprintln!("未知按键字符串：{}", other);
            Key::Unknown(0)
        }
    }
}

fn send_event(event_type: EventType) {
    if let Err(SimulateError) = simulate(&event_type) {
        eprintln!("模拟事件失败：{:?}", event_type);
    }
}

#[tokio::main]
async fn main() {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "ws://127.0.0.1:9000".to_string());

    println!("正在连接服务端：{}", addr);
    let (ws_stream, _) = connect_async(&addr)
        .await
        .expect("连接失败，请确认服务端已启动");
    println!("已连接！移动本机鼠标即可夺取键盘控制权");

    let (mut ws_write, mut ws_read) = ws_stream.split();

    // ---------- Claim 消息通道：rdev 线程 → WebSocket 写任务 ----------
    // 容量 4 即可，移动鼠标时每 200ms 最多发一次
    let (claim_tx, mut claim_rx) = mpsc::channel::<()>(4);

    // ---------- rdev 监听线程（本机鼠标移动时触发 Claim）----------
    {
        // 防抖标志：is_owner=true 时说明客户端已经"持有"键盘，不重复发 Claim
        let is_owner: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
        let is_owner_rdev = is_owner.clone();
        let claim_tx_rdev = claim_tx.clone();

        std::thread::spawn(move || {
            // 上次发 Claim 的时间，防止鼠标连续移动时每帧都发
            let mut last_claim = Instant::now() - Duration::from_secs(10);

            listen(move |event| {
                if let EventType::MouseMove { .. } = event.event_type {
                    let now = Instant::now();
                    // 200ms 内只发一次 Claim
                    if now.duration_since(last_claim) >= Duration::from_millis(200) {
                        last_claim = now;
                        if !is_owner_rdev.load(Ordering::Relaxed) {
                            println!("🖱  本机鼠标移动 → 发送 Claim，争夺键盘控制权...");
                        }
                        let _ = claim_tx_rdev.try_send(());
                    }
                }
            })
            .expect("rdev listen 失败");
        });
    }

    // ---------- WebSocket 写任务：把 Claim 消息发给服务端 ----------
    let write_task = tokio::spawn(async move {
        while claim_rx.recv().await.is_some() {
            if ws_write
                .send(Message::Text("Claim".into()))
                .await
                .is_err()
            {
                break;
            }
        }
    });

    // ---------- WebSocket 读任务：接收键盘事件并注入 ----------
    while let Some(msg) = ws_read.next().await {
        match msg {
            Ok(Message::Text(text)) => {
                match serde_json::from_str::<InputEvent>(&text) {
                    Ok(InputEvent::KeyDown { key }) => {
                        send_event(EventType::KeyPress(str_to_key(&key)));
                    }
                    Ok(InputEvent::KeyUp { key }) => {
                        send_event(EventType::KeyRelease(str_to_key(&key)));
                    }
                    Err(e) => eprintln!("解析失败：{} | 原始：{}", e, text),
                }
            }
            Ok(Message::Close(_)) => {
                println!("服务端关闭连接");
                break;
            }
            Err(e) => {
                eprintln!("WebSocket 错误：{}", e);
                break;
            }
            _ => {}
        }
    }

    write_task.abort();
}
