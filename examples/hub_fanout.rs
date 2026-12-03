// hub가 체결 한 건을 연결 N개의 큐에 넣는 데 걸리는 시간을 잰다.
// 사용: cargo run --release --example hub_fanout -- [발행 사이에 쉬는 마이크로초, 기본 0]
// 조건마다 두 번 잰다. 큐를 들고만 있을 때와, 연결 태스크처럼 큐마다 recv에서 기다리는 태스크를 띄웠을 때다.
use std::sync::Arc;
use std::time::{Duration, Instant};
use ws_trade_server::hub::Hub;

const ROUNDS: usize = 200;

// /topic을 발행한 직후 구독자가 하나뿐인 /probe를 발행하고, 그 한 건이 도착할 때까지를 잰다.
// hub는 명령을 차례로 처리하므로 /probe는 /topic을 큐 N개에 다 넣은 뒤에 나온다.
async fn measure(connections: u64, waiting: bool, gap: Duration) -> u64 {
    let hub = Hub::spawn();
    let mut held = Vec::new();
    for conn in 0..connections {
        let (mut queue, kicked) = hub.connect(conn, 1024).await;
        hub.subscribe(conn, "0".into(), "/topic".into(), None).await;
        if waiting {
            // 소켓에 쓰지는 않고 받은 것을 버린다. hub가 큐에 넣을 때마다 이 태스크를 깨운다.
            tokio::spawn(async move {
                let _kicked = kicked;
                while queue.recv().await.is_some() {}
            });
        } else {
            held.push((queue, kicked));
        }
    }
    let (mut probe, _kicked) = hub.connect(connections, 1024).await;
    hub.subscribe(connections, "0".into(), "/probe".into(), None).await;
    let body: Arc<str> = Arc::from("x".repeat(248));
    let mut nanos = Vec::with_capacity(ROUNDS);
    for _ in 0..ROUNDS {
        if !gap.is_zero() {
            tokio::time::sleep(gap).await;
        }
        let start = Instant::now();
        hub.publish("/topic".into(), body.clone()).await;
        hub.publish("/probe".into(), body.clone()).await;
        probe.recv().await;
        nanos.push(start.elapsed().as_nanos() as u64);
        for (queue, _) in &mut held {
            let _ = queue.try_recv();
        }
    }
    nanos.sort_unstable();
    nanos[nanos.len() / 2]
}

#[tokio::main]
async fn main() {
    let gap = std::env::args().nth(1).map(|micros| micros.parse().expect("쉬는 시간은 마이크로초 정수다")).unwrap_or(0);
    let gap = Duration::from_micros(gap);
    println!("발행 사이에 쉬는 시간 {gap:?}, 조건마다 {ROUNDS}건의 중앙값");
    for connections in [100u64, 1_000, 10_000] {
        let held = measure(connections, false, gap).await;
        let waiting = measure(connections, true, gap).await;
        let per = |nanos: u64| (nanos as f64 / connections as f64).round();
        println!(
            "연결 {connections}개: 큐만 {:.3}ms(연결당 {}ns), 기다리는 태스크 {:.3}ms(연결당 {}ns)",
            held as f64 / 1e6,
            per(held),
            waiting as f64 / 1e6,
            per(waiting)
        );
    }
}
