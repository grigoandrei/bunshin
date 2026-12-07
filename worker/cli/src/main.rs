use std::time::Duration;

#[tokio::main]
async fn main() {
    let url = std::env::args().nth(1).expect("usage: cli <url>");
    engine::run_schedule(url, 100, Duration::from_secs(5)).await;
}
