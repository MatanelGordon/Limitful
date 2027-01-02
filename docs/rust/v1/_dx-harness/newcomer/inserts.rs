use limitful::{AsyncAccumulator, Batch, Overflow, Shutdown};
use std::{sync::Arc, time::Duration};
use tokio_postgres::NoTls;

// No Clone and no Arc: a whole-batch failure reaches every caller as Error::BatchFailed,
// which shares one Arc<InsertError> itself.
#[derive(Debug, thiserror::Error)]
enum InsertError {
    #[error("database: {0}")]
    Database(#[from] tokio_postgres::Error),
    #[error("expected {expected} inserts, got {actual}")]
    Count { expected: usize, actual: u64 },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Local PostgreSQL: CREATE TABLE audit (id bigint PRIMARY KEY, message text NOT NULL);
    let (db, connection) = tokio_postgres::connect("host=localhost dbname=app", NoTls).await?;
    let driver = tokio::spawn(connection);
    let db = Arc::new(db);
    let inserts = AsyncAccumulator::builder(move |rows: Batch<(i64, String)>| {
        let db = db.clone();
        async move {
            let (ids, messages): (Vec<_>, Vec<_>) = rows.into_vec().into_iter().unzip();
            let actual = db.execute(
                "INSERT INTO audit (id, message) SELECT * FROM unnest($1::bigint[], $2::text[])",
                &[&ids, &messages],
            ).await?;
            if actual != ids.len() as u64 {
                return Err(InsertError::Count {
                    expected: ids.len(),
                    actual,
                });
            }
            Ok(ids.iter().map(|_| Ok(())).collect())
        }
    })
    .max_batch_size(16)
    .accumulation_interval(Duration::from_millis(10))
    .max_concurrent_batches(1)
    .max_queued(64)
    .overflow(Overflow::Wait { max_waiting: 32 })
    .build()?;

    // Each producer awaits its own result. Don't fail fast and abandon the others.
    let producers = (0..32_i64).map(|id| {
        let writer = inserts.clone();
        tokio::spawn(async move { writer.submit((id, format!("received event {id}"))).await })
    });
    let mut failures = 0;
    for result in futures::future::join_all(producers).await {
        if !matches!(result, Ok(Ok(()))) {
            failures += 1;
            eprintln!("producer failed: {result:?}");
        }
    }
    inserts.close(Shutdown::Drain);
    inserts.closed().await;
    drop(inserts); // release the last client before awaiting the connection task
    driver.await??;
    anyhow::ensure!(failures == 0, "{failures} inserts unconfirmed");
    Ok(())
}
