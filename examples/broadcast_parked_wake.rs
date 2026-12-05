//! Publish cost on a broadcast queue while a consumer is parked.
//!
//! `burst`: a consumer thread parks, the producer publishes a burst of
//! `BURST` values back to back, the consumer drains them and parks again.
//!
//! `killed`: a consumer process parks and is killed, then the producer
//! publishes `PUBLISHES` values.
//!
//! Each run prints the publishes made and the time per publish. On Linux, count
//! the wake syscalls of a run with
//! `strace -f -qq -e trace=futex -o futex.log <binary> <mode>` and
//! `grep -c 'FUTEX_WAKE,' futex.log`.

use shaq::broadcast::{Broadcast, BroadcastConfig, Producer};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const BURST: u64 = 64;
const BURSTS: u64 = 1_000;
const PUBLISHES: u64 = 1_000_000;
const CAPACITY: usize = 1 << 21;
const PARK_SETTLE: Duration = Duration::from_millis(2);
const CHILD_SETTLE: Duration = Duration::from_millis(200);
const PATIENCE: Duration = Duration::from_secs(3600);

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["burst"] => burst(),
        ["killed"] => killed(),
        ["park", path] => park(Path::new(path)),
        _ => {
            eprintln!("usage: broadcast_parked_wake burst|killed");
            std::process::exit(2);
        }
    }
}

fn burst() {
    let path = queue_path();
    let (broadcast, mut producer) = create(&path);
    let mut consumer = broadcast.consumer().unwrap();
    let reader = thread::spawn(move || {
        for _ in 0..BURST * BURSTS {
            consumer.read_timeout(PATIENCE).unwrap();
        }
    });

    let mut publishing = Duration::ZERO;
    for _ in 0..BURSTS {
        thread::sleep(PARK_SETTLE);
        let started = Instant::now();
        for value in 0..BURST {
            producer.try_write(value).unwrap();
        }
        publishing += started.elapsed();
    }
    reader.join().unwrap();
    report("burst to a parked consumer", BURST * BURSTS, publishing);
    let _ = std::fs::remove_file(path);
}

fn killed() {
    let path = queue_path();
    let (_broadcast, mut producer) = create(&path);
    let mut child = spawn_parked_consumer(&path);
    thread::sleep(CHILD_SETTLE);
    child.kill().unwrap();
    child.wait().unwrap();

    let started = Instant::now();
    for value in 0..PUBLISHES {
        producer.try_write(value).unwrap();
    }
    report(
        "after a consumer was killed while parked",
        PUBLISHES,
        started.elapsed(),
    );
    let _ = std::fs::remove_file(path);
}

fn park(path: &Path) {
    let file = File::options().read(true).write(true).open(path).unwrap();
    // SAFETY: the parent created the queue with the same `u64` payload.
    let broadcast = unsafe { Broadcast::<u64>::join(&file) }.unwrap();
    let mut consumer = broadcast.consumer().unwrap();
    let _ = consumer.read_timeout(PATIENCE);
}

fn create(path: &Path) -> (Broadcast<u64>, Producer<u64>) {
    let _ = std::fs::remove_file(path);
    let file = File::options()
        .create_new(true)
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let config = BroadcastConfig {
        capacity: CAPACITY,
        producer_slots: 1,
        consumer_slots: 2,
    };
    // SAFETY: the file is new and is initialized once, here, with `u64` payloads.
    let broadcast = unsafe { Broadcast::<u64>::create(&file, config) }.unwrap();
    let producer = broadcast.producer().unwrap();
    (broadcast, producer)
}

fn spawn_parked_consumer(path: &Path) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .arg("park")
        .arg(path)
        .stdin(Stdio::null())
        .spawn()
        .unwrap()
}

fn queue_path() -> PathBuf {
    std::env::temp_dir().join(format!("shaq-parked-wake-{}", std::process::id()))
}

fn report(case: &str, publishes: u64, elapsed: Duration) {
    let per_publish = elapsed.as_nanos() as f64 / publishes as f64;
    println!("{case}: {publishes} publishes, {per_publish:.1} ns per publish");
}
