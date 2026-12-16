//! Deterministic checks for the opt-in workloads.
#[path = "../examples/performance/workload.rs"]
mod workload;

#[tokio::test(start_paused = true)]
async fn four_maps_increment_every_input_four_times() {
    assert_eq!(workload::stream_sum(3, false).await, 3);
    assert_eq!(workload::stream_sum(3, true).await, 15);
}

#[tokio::test(start_paused = true)]
async fn yielding_reader_stalls_more_sends_than_eager_reader_without_loss() {
    let (eager, _) = workload::transfer(256, false).await.unwrap();
    let (slow, peak) = workload::transfer(256, true).await.unwrap();
    assert_eq!(peak, 64);
    assert!(slow > eager, "{slow} vs {eager}");
}
