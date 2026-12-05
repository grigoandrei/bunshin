use std::time::Duration;

#[tokio::main]
async fn main() {
    engine::run_schedule(1000, Duration::from_secs(3)).await;
}
