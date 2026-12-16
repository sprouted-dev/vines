use std::hint::black_box;
use std::num::NonZeroUsize;
use std::time::Duration;

use futures::{stream, StreamExt};
use vines::cancel::CancelScope;
use vines::frame::Frame;
use vines::ops::map;
use vines::policy::{Loss, ObserverPolicy, Overflow, SourceDecl};
use vines::run::{Exit, Outcome, RunBuilder};

type Failure = Box<dyn std::error::Error>;

pub(crate) async fn stream_sum(count: u64, mapped: bool) -> u64 {
    // Keep the input and each stage observable even under release optimization.
    let input = stream::iter(0..count).map(black_box);
    let step = |x: u64| black_box(x + 1);
    if mapped {
        map(map(map(map(input, step), step), step), step)
            .fold(0, |sum, x| async move { sum + x })
            .await
    } else {
        input.fold(0, |sum, x| async move { sum + x }).await
    }
}

pub(crate) async fn transfer(count: u64, slow: bool) -> Result<(u64, usize), Failure> {
    let mut builder = RunBuilder::new(SourceDecl::with_backpressure(), Duration::from_secs(5))?;
    let capacity = NonZeroUsize::new(64).ok_or("zero capacity")?;
    let mut observer = builder.observe(
        "reader",
        ObserverPolicy::new(capacity, Overflow::StopProducer).loss(Loss::None),
    )?;
    let run = builder.spawn(&CancelScope::new(), |mut ctx| async move {
        let mut waits = 0;
        for item in 0..count {
            let mut send = std::pin::pin!(ctx.emit(item));
            let result = match futures::poll!(&mut send) {
                std::task::Poll::Ready(result) => result,
                std::task::Poll::Pending => {
                    waits += 1;
                    send.await
                }
            };
            if result.is_err() {
                return Exit::Failed("emit failed");
            }
        }
        Exit::Completed(waits)
    });

    let mut received = 0;
    loop {
        match observer.next().await {
            Some(Frame::Item { seq, item }) => {
                assert_eq!((seq, item), (received, received));
                received += 1;
                if slow {
                    tokio::task::yield_now().await;
                }
            }
            Some(Frame::End(end)) if end.coverage.is_complete() => break,
            other => panic!("incomplete stream: {other:?}"),
        }
    }
    assert_eq!(received, count);
    let peak = observer.counts().peak_depth;
    assert!(peak <= capacity.get());
    let Ok(Outcome::Completed(waits)) = run.finish().await.answer() else {
        return Err("producer did not complete".into());
    };
    if slow && count > 64 {
        assert_eq!(peak, capacity.get());
        assert!(waits > 0);
    }
    Ok((waits, peak))
}
