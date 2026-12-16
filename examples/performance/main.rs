//! Single-sample worker for the standalone performance report.
mod workload;

use std::io::{self, Write};
use std::time::Instant;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let case = args.next().ok_or("missing case")?;
    let count = u64::from(args.next().ok_or("missing count")?.parse::<u32>()?);
    assert!(count > 64);
    let start = Instant::now();
    let (waits, peak) = match case.as_str() {
        "plain" | "map4" => {
            let mapped = case == "map4";
            let sum = workload::stream_sum(count, mapped).await;
            assert_eq!(sum, count * (count - 1) / 2 + u64::from(mapped) * count * 4);
            (0, 0)
        }
        "drain" | "slow" => workload::transfer(count, case == "slow").await?,
        _ => return Err("unknown case".into()),
    };
    let elapsed = start.elapsed().as_nanos();
    writeln!(io::stdout(), "{elapsed} {waits} {peak}")?;
    Ok(())
}
