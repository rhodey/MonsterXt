use crate::setup::error;
use bytes::Bytes;
use futures_util::{StreamExt, stream::FuturesUnordered};
use monsterxt::{error::Result, gate::Gate};
use serde::Serialize;
use std::{
    future::Future,
    time::{Duration, Instant},
};

struct Batch {
    first: u64,
    run: String,
    cmd_seq: i64,
    values: Vec<Bytes>,
    latency: Duration,
}

fn submit(gate: &Gate, first: u64, size: usize) -> impl Future<Output = Result<Batch>> + use<> {
    let inputs = (first..first + size as u64)
        .map(|sample| Bytes::copy_from_slice(&sample.to_le_bytes()))
        .collect();
    let start = Instant::now();
    let operation = gate.append_batch(inputs);
    async move {
        let (run, cmd_seq, values) = operation.await?;
        Ok(Batch {
            first,
            run,
            cmd_seq,
            values,
            latency: start.elapsed(),
        })
    }
}

// The guest sums the last eight samples. Consecutive inputs make every expected
// output distinct, including across batch boundaries and the warmup/measurement boundary.
fn check(batch: &Batch, size: usize, run: &str) -> Result<()> {
    if batch.run != run || batch.values.len() != size {
        return Err(error("unexpected run or result count"));
    }
    for (sample, value) in (batch.first..).zip(&batch.values) {
        let count = sample.min(8);
        let expected = count * (2 * sample - count + 1) / 2;
        if value.as_ref() != expected.to_le_bytes() {
            return Err(error(format!("unexpected rolling sum for sample {sample}")));
        }
    }
    Ok(())
}

#[derive(Serialize)]
pub struct Phase {
    batches: usize,
    commands: usize,
    elapsed_secs: f64,
    commands_per_sec: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    last_cmd_seq: i64,
}

pub async fn phase(
    gate: &Gate,
    run: &str,
    next_sample: &mut u64,
    size: usize,
    window: usize,
    seconds: u64,
) -> Result<Phase> {
    if !(1..=8192).contains(&size) || !(1..=256).contains(&window) || !(1..=3600).contains(&seconds)
    {
        return Err(error("invalid batch size, window, or duration"));
    }
    let started = Instant::now();
    let deadline = started + Duration::from_secs(seconds);
    let mut pending = FuturesUnordered::new();
    let mut samples = Vec::new();
    let mut last_cmd_seq = 0;
    loop {
        while pending.len() < window && Instant::now() < deadline {
            pending.push(submit(gate, *next_sample, size));
            *next_sample += size as u64;
        }
        let Some(result) = pending.next().await else {
            break;
        };
        let batch = result?;
        check(&batch, size, run)?;
        samples.push(batch.latency);
        last_cmd_seq = last_cmd_seq.max(batch.cmd_seq);
    }
    let elapsed_secs = started.elapsed().as_secs_f64();
    if samples.is_empty() {
        return Err(error("no completed batches"));
    }
    samples.sort_unstable();
    let batches = samples.len();
    let commands = batches * size;
    let percentile = |p: usize| samples[(batches * p).div_ceil(100) - 1].as_secs_f64() * 1000.0;
    Ok(Phase {
        batches,
        commands,
        elapsed_secs,
        commands_per_sec: commands as f64 / elapsed_secs,
        p50_ms: percentile(50),
        p95_ms: percentile(95),
        p99_ms: percentile(99),
        last_cmd_seq,
    })
}
