use std::sync::{Arc, Mutex};
use std::time::Duration;

use hdrhistogram::Histogram;
use tokio::time::{Instant, sleep_until};

/// Fires `rate` times per second for `duration`.
/// Each fire records its send lag. A reporter prints a summary every second.
pub async fn run_schedule(rate: u32, duration: Duration) {
    let interval = Duration::from_secs(1) / rate;
    let total: u32 = rate * (duration.as_secs() as u32);

    // Values are in microseconds. Range 1 µs to 60 s. 3 significant digits.
    let hist = Arc::new(Mutex::new(
        Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap(),
    ));

    // Reporter task. Runs once per second.
    let reporter_hist = Arc::clone(&hist);
    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel::<()>();
    let reporter = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.tick().await; // The first tick fires at once. Skip it.
        loop {
            tokio::select! {
                _ = tick.tick() => {
                    report(&reporter_hist);
                }

                _ = &mut done_rx => {
                    report(&reporter_hist);
                    break;
                }
            }
        }
    });

    let start = Instant::now();
    for n in 0..total {
        let scheduled = start + interval * n;
        sleep_until(scheduled).await;

        // TODO 4: make a handle to the histogram for this task.
        let handle = Arc::clone(&hist);

        tokio::spawn(async move {
            let lag = Instant::now().duration_since(scheduled);
            // TODO 5: lock the histogram and record lag in microseconds.
            let mut histo = handle.lock().unwrap();
            // Look at Duration::as_micros() and Histogram::record().
            let micros = lag.as_micros() as u64;
            histo.record(micros).unwrap();
        });
    }
    done_tx.send(()).unwrap();
    reporter.await.unwrap();

}

fn report(hist: &Mutex<Histogram<u64>>) {
    let mut h = hist.lock().unwrap();
    let p99 = h.value_at_quantile(0.99);
    let count = h.len();
    let p50 = h.value_at_quantile(0.50);
    let max = h.max();
    println!("count={count} p50={p50}µs p99={p99}µs max={max}µs");

    // Then reset it so each line covers one second.
     h.reset();

}
