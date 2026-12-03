// 발행 사이를 잠으로 쉴 때와 빈 루프로 기다릴 때 hub의 배분 시간이 어떻게 다른지 본다.
// 스레드 하나짜리 런타임이라 main과 hub가 같은 스레드에서 돈다. 사용: cargo run --release --example hub_idle
use std::sync::Arc;
use std::time::{Duration, Instant};
use ws_trade_server::hub::Hub;

const CONNECTIONS: u64 = 10_000;
const GAP: Duration = Duration::from_millis(67);

#[derive(Clone, Copy)]
enum Rest {
    None,
    Sleep,
    Spin,
}

// 재는 방법은 hub_fanout과 같다. /topic을 발행한 직후 /probe를 발행하고 그 한 건이 도착할 때까지를 잰다.
async fn measure(rest: Rest) -> u64 {
    let hub = Hub::spawn();
    let mut held = Vec::new();
    for conn in 0..CONNECTIONS {
        let handles = hub.connect(conn, 1024).await;
        hub.subscribe(conn, "0".into(), "/topic".into(), None).await;
        held.push(handles);
    }
    let (mut probe, _kicked) = hub.connect(CONNECTIONS, 1024).await;
    hub.subscribe(CONNECTIONS, "0".into(), "/probe".into(), None).await;
    let body: Arc<str> = Arc::from("x".repeat(248));
    let mut nanos = Vec::new();
    for _ in 0..100 {
        match rest {
            Rest::None => {}
            Rest::Sleep => tokio::time::sleep(GAP).await,
            Rest::Spin => {
                let until = Instant::now() + GAP;
                while Instant::now() < until {
                    std::hint::spin_loop();
                }
            }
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

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let millis = |nanos: u64| nanos as f64 / 1e6;
    let (none, sleep, spin) = (measure(Rest::None).await, measure(Rest::Sleep).await, measure(Rest::Spin).await);
    println!(
        "연결 {CONNECTIONS}개: 연달아 {:.3}ms, 67ms 잠 {:.3}ms, 67ms 빈 루프 {:.3}ms",
        millis(none),
        millis(sleep),
        millis(spin)
    );
}
