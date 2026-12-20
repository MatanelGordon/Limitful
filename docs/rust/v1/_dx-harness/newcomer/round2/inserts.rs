//! Round 2 newcomer program 2: batch database inserts from many concurrent
//! producers, with a bounded queue and correct shutdown. Written from
//! docs/rust/v1 alone (async-accumulator.md, controller.md, README).

use limitful::{AsyncAccumulator, Batch, CancellationToken, Error, Overflow, Shutdown};
use std::{sync::Arc, time::Duration};
use tokio::{sync::mpsc, task::JoinSet};
use tokio_postgres::Client;

#[derive(Clone, Debug)]
pub struct Reading {
    pub sensor: i64,
    pub celsius: f64,
}

/// tokio_postgres::Error is not Clone, and need not be: a whole batch's `Err` reaches
/// every caller as `Error::BatchFailed`, which shares one `Arc` of it.
type DbError = tokio_postgres::Error;

fn reading_writer(
    client: Arc<Client>,
) -> Result<AsyncAccumulator<Reading, (), DbError>, limitful::ConfigError> {
    AsyncAccumulator::builder(move |readings: Batch<Reading>| {
        let client = client.clone();
        async move {
            let count = readings.len();
            // One multi-row INSERT per batch.
            let mut sql = String::from("INSERT INTO readings (sensor, celsius) VALUES ");
            let mut params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = Vec::new();
            for (i, reading) in readings.iter().enumerate() {
                if i > 0 {
                    sql.push(',');
                }
                sql.push_str(&format!("(${}, ${})", 2 * i + 1, 2 * i + 2));
                params.push(&reading.sensor);
                params.push(&reading.celsius);
            }
            client.execute(&sql, &params).await?;
            Ok((0..count).map(|_| Ok(())).collect()) // positional: one result per reading, in order
        }
    })
    .name("readings")
    .max_batch_size(500)
    .accumulation_interval(Duration::from_millis(50))
    .max_queued(20_000)
    .overflow(Overflow::Wait { max_waiting: 2_000 }) // producers wait for room, bounded
    .pre_admission_timeout(Duration::from_secs(5))
    .max_concurrent_batches(4)
    .build()
}

#[derive(Debug, Default)]
struct Report {
    written: u64,
    failed: u64,
    producer_panics: u64,
}

/// `sources` are the producers' channels (one per sensor gateway). `stop`
/// ends intake; everything already accepted is still written.
async fn ingest(
    sources: Vec<mpsc::Receiver<Reading>>,
    client: Arc<Client>,
    stop: CancellationToken,
) -> anyhow::Result<Report> {
    let writer = reading_writer(client)?;

    let mut producers = JoinSet::new();
    for mut source in sources {
        let (writer, stop) = (writer.clone(), stop.clone());
        producers.spawn(async move {
            let mut report = Report::default();
            loop {
                let reading = tokio::select! {
                    () = stop.cancelled() => break, // 1. stop intake
                    next = source.recv() => match next {
                        Some(reading) => reading,
                        None => break,
                    },
                };
                match writer.submit(reading).await {
                    Ok(()) => report.written += 1,
                    Err(Error::BatchFailed { batch_id, error }) => {
                        report.failed += 1;
                        eprintln!("batch {batch_id} failed: {error}");
                    }
                    Err(error) => {
                        report.failed += 1; // timed out waiting for room, or shutting down
                        eprintln!("reading not written: {error}");
                    }
                }
            }
            report
        });
    }

    // 2. Join every producer, never `?` early, so shutdown always runs.
    let mut total = Report::default();
    while let Some(joined) = producers.join_next().await {
        match joined {
            Ok(report) => {
                total.written += report.written;
                total.failed += report.failed;
            }
            Err(_) => total.producer_panics += 1,
        }
    }
    // 3. Flush the partial batch and wait for every batch to finish.
    writer.close(Shutdown::Drain);
    tokio::time::timeout(Duration::from_secs(30), writer.closed()).await?;
    Ok(total)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let (client, connection) = tokio_postgres::connect(
        "host=localhost user=app dbname=telemetry",
        tokio_postgres::NoTls,
    )
    .await?;
    let driver = tokio::spawn(connection);
    let client = Arc::new(client);

    let stop = CancellationToken::new();
    let (senders, receivers): (Vec<_>, Vec<_>) = (0..16).map(|_| mpsc::channel(1_000)).unzip();
    for (gateway, tx) in senders.into_iter().enumerate() {
        tokio::spawn(async move {
            for n in 0..10_000 {
                let reading = Reading {
                    sensor: (gateway * 100 + n % 100) as i64,
                    celsius: 20.0 + (n % 7) as f64,
                };
                if tx.send(reading).await.is_err() {
                    break;
                }
            }
        });
    }
    tokio::spawn({
        let stop = stop.clone();
        async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                stop.cancel();
            }
        }
    });

    let report = ingest(receivers, client.clone(), stop).await?;
    println!("{report:?}");

    drop(client); // the connection task ends when the last client handle drops
    driver.await??;
    Ok(())
}
