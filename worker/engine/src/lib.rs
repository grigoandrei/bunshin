use std::sync::{Arc, Mutex};
use std::time::Duration;

use hdrhistogram::Histogram;
use tokio::time::{Instant, sleep_until};
use tokio_util::task::TaskTracker;
use tokio::sync::Semaphore;

/// Everything the worker measures in one second.
struct Stats {
    lag: Histogram<u64>,     // sent minus scheduled
    latency: Histogram<u64>, // response minus scheduled
    ok: u64,
    errors: u64,
    dropped: u64,
}

impl Stats {
    fn new() -> Self {
        Stats {
            lag: new_hist(),
            latency: new_hist(),
            ok: 0,
            errors: 0,
            dropped: 0,
        }
    }
}

// Range 1 µs to 60 s. 3 significant digits.
fn new_hist() -> Histogram<u64> {
    Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap()
}

/// Sends GET `url` at `rate` per second for `duration`.
/// A reporter prints a summary every second.
pub async fn run_schedule(url: String, rate: u32, duration: Duration) {
    let timeout = Duration::from_secs(10);
    let max_in_flight = (rate as u64 * timeout.as_secs()) as usize;
    let interval = Duration::from_secs(1) / rate;
    let total: u32 = rate * (duration.as_secs() as u32);

    let stats = Arc::new(Mutex::new(Stats::new()));

    let permits = Arc::new(Semaphore::new(max_in_flight));

    let client = reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .unwrap();

    let reporter_stats = Arc::clone(&stats);
    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel::<()>();
    let reporter = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.tick().await;
        loop {
            tokio::select! {
                _ = tick.tick() => {
                    report(&reporter_stats);
                }
                _ = &mut done_rx => {
                    report(&reporter_stats);
                    break;
                }
            }
        }
    });

    let tracker = TaskTracker::new();
    let start = Instant::now();
    for n in 0..total {
        let scheduled = start + interval * n;
        sleep_until(scheduled).await;
        let permit = match Arc::clone(&permits).try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
               stats.lock().unwrap().dropped += 1;
               continue;
            }
        };

        let stats = Arc::clone(&stats);
        let client = client.clone();
        let url = url.clone();

        tracker.spawn(async move {
            let _permit = permit;
            let sent = Instant::now();
            let result = client.get(&url).send().await;
            let done = Instant::now();

            let lag: u64 = (sent - scheduled).as_micros() as u64;
            let latency: u64 = (done - scheduled).as_micros() as u64;

            let mut s = stats.lock().unwrap();
            s.lag.record(lag).unwrap();
            s.latency.record(latency).unwrap();

            match result {
                Ok(resp) if resp.status().is_success() => s.ok += 1,
                _ => s.errors += 1
            }
        });
    }

    tracker.close();
    tracker.wait().await;

    done_tx.send(()).unwrap();
    reporter.await.unwrap();
}

fn report(stats: &Mutex<Stats>) {
    let mut s = stats.lock().unwrap();

    let p50 = s.latency.value_at_quantile(0.50);
    let p99 = s.latency.value_at_quantile(0.99);
    let lag_p99 = s.lag.value_at_quantile(0.99);
    let max = s.latency.max();
    println!(
        "ok={} errors={} dropped={} p50={p50}µs p99={p99}µs max={max}µs lag_p99={lag_p99}µs",
        s.ok, s.errors, s.dropped
    );
    *s = Stats::new();

}
