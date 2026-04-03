# 服务端（被控机，有物理键鼠的电脑）
cargo run --bin server

# 客户端（受控机，传入服务端 IP）
cargo run --bin client ws://192.168.1.100:9000
