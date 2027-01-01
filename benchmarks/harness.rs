// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::hint::black_box;
use std::num::NonZeroUsize;
use std::time::Duration;
use std::time::Instant;

use clap::Parser;

type Implementation<'a> = (&'a str, &'a dyn Fn(Bencher));

#[derive(Parser)]
#[command(about = "Compare implementations at a fixed amount of work.")]
struct Options {
    /// Select scenario names containing all these substrings.
    filters: Vec<String>,
    /// Match a complete scenario name instead of substrings.
    #[arg(long)]
    exact: bool,
    /// List matching scenarios, rounds and implementations without running them.
    #[arg(long, conflicts_with = "test")]
    list: bool,
    /// Exercise each workload once without timing.
    #[arg(long)]
    test: bool,
    /// Number of measured repetitions per implementation.
    #[arg(long, default_value = "5")]
    repeat: NonZeroUsize,
    /// Override the scenario's fixed rounds (equally for all implementations).
    #[arg(long)]
    rounds: Option<NonZeroUsize>,
    /// Run only the scenario's DataSketches reference, e.g. to choose its fixed work size.
    #[arg(long)]
    baseline_only: bool,
    /// Select scenarios that compare DataSketches with another library.
    #[arg(long, conflicts_with = "baseline_only")]
    peers_only: bool,
    /// Include individual elapsed times in their original order.
    #[arg(long)]
    raw: bool,
    // Cargo passes this flag to harness-free executables.
    #[arg(long = "bench", hide = true)]
    _bench: bool,
}

pub struct Runner {
    options: Options,
    matched: usize,
}

impl Runner {
    pub fn from_args() -> Self {
        Self {
            options: Options::parse(),
            matched: 0,
        }
    }

    /// Runs a workload with a fixed number of rounds.
    pub fn case(&mut self, name: impl AsRef<str>, rounds: usize, workload: impl Fn(Bencher)) {
        self.compare(name.as_ref(), rounds, &[("DataSketches", &workload)]);
    }

    /// Compares different ways to perform the same work with DataSketches.
    pub fn compare(&mut self, name: &str, rounds: usize, implementations: &[Implementation<'_>]) {
        if !self.options.peers_only {
            self.run(name, rounds, implementations);
        }
    }

    /// Compares libraries with the first DataSketches implementation as the reference.
    pub fn compare_peers(
        &mut self,
        name: &str,
        rounds: usize,
        implementations: &[Implementation<'_>],
    ) {
        self.run(name, rounds, implementations);
    }

    fn run(&mut self, name: &str, rounds: usize, implementations: &[Implementation<'_>]) {
        if !self.options.filters.iter().all(|filter| {
            if self.options.exact {
                name == filter
            } else {
                name.contains(filter)
            }
        }) {
            return;
        }
        self.matched += 1;
        let rounds = if self.options.test {
            1
        } else {
            self.options.rounds.map_or(rounds, NonZeroUsize::get)
        };
        assert!(rounds > 0, "{name}: need at least one round");
        assert!(
            !implementations.is_empty(),
            "{name}: missing reference implementation"
        );
        let implementations = if self.options.baseline_only {
            &implementations[..1]
        } else {
            implementations
        };
        if self.options.list {
            let names = implementations
                .iter()
                .map(|(label, _)| *label)
                .collect::<Vec<_>>();
            println!("{name}  {rounds} rounds  [{}]", names.join(", "));
            return;
        }
        if self.options.test {
            for (label, workload) in implementations {
                workload(Bencher { rounds });
                println!("ok  {name} / {label}");
            }
            return;
        }

        let repeat = self.options.repeat.get();
        let mut samples = vec![Vec::with_capacity(repeat); implementations.len()];
        for repetition in 0..repeat {
            // Interleave peers and rotate the first one so any one adapter does not always run
            // cold.
            for offset in 0..implementations.len() {
                let index = (repetition + offset) % implementations.len();
                let workload = implementations[index].1;
                let start = Instant::now();
                workload(Bencher { rounds });
                samples[index].push(start.elapsed());
            }
        }
        println!(
            "\n{name}  ({rounds} rounds, {repeat} runs; reference: {})",
            implementations[0].0
        );
        println!(
            "  {:<16} {:>10} {:>15} {:>9}",
            "implementation", "median ms", "min..max ms", "vs ref"
        );
        let reference = summary(&samples[0]).1;
        for ((label, _), times) in implementations.iter().zip(&samples) {
            let (min, median, max) = summary(times);
            let range = format!("{}..{}", min.as_millis(), max.as_millis());
            let ratio = if reference.is_zero() {
                String::from("n/a")
            } else {
                format!("{:.2}x", median.as_secs_f64() / reference.as_secs_f64())
            };
            print!(
                "  {label:<16} {:>10} {range:>15} {ratio:>9}",
                median.as_millis()
            );
            if self.options.raw {
                print!(
                    "  {:?}",
                    times.iter().map(Duration::as_millis).collect::<Vec<_>>()
                );
            }
            println!();
        }
    }

    pub fn finish(self) {
        if self.matched == 0 {
            eprintln!("No matching scenarios. Use --list for this target.");
            std::process::exit(1);
        }
    }
}

fn summary(samples: &[Duration]) -> (Duration, Duration, Duration) {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let lo = sorted[(sorted.len() - 1) / 2];
    let hi = sorted[sorted.len() / 2];
    (sorted[0], lo + (hi - lo) / 2, sorted[sorted.len() - 1])
}

/// Executes fixed rounds, including output destruction, inside the timed workload.
pub struct Bencher {
    rounds: usize,
}

impl Bencher {
    pub fn bench_local<O>(self, mut operation: impl FnMut() -> O) {
        for _ in 0..self.rounds {
            black_box(operation());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::cell::RefCell;

    use super::*;

    #[test]
    fn repeated_workloads_recreate_state_and_finish_cleanup() {
        let options = Options::try_parse_from(["bench", "--repeat", "3", "--rounds", "7"]).unwrap();
        let live = Cell::new(0);
        let completed = Cell::new(0);
        struct Output<'a>(&'a Cell<usize>);
        impl Drop for Output<'_> {
            fn drop(&mut self) {
                self.0.set(self.0.get() - 1);
            }
        }
        let mut runner = Runner {
            options,
            matched: 0,
        };
        runner.case("lifecycle", 100, |bencher| {
            assert_eq!(live.get(), 0);
            let mut rounds = 0;
            bencher.bench_local(|| {
                assert_eq!(live.get(), 0);
                live.set(1);
                rounds += 1;
                Output(&live)
            });
            assert_eq!(rounds, 7);
            assert_eq!(live.get(), 0);
            completed.set(completed.get() + 1);
        });
        assert_eq!(completed.get(), 3);
    }

    #[test]
    fn peers_share_work_and_rotate_across_repetitions() {
        let options = Options::try_parse_from(["bench", "--repeat", "3", "--rounds", "7"]).unwrap();
        let mut runner = Runner {
            options,
            matched: 0,
        };
        let order = RefCell::new(Vec::new());
        let workload = |label, b: Bencher| {
            let mut n = 0;
            b.bench_local(|| n += 1);
            order.borrow_mut().push((label, n));
        };
        runner.compare(
            "roundtrip",
            100,
            &[
                ("ref", &|b| workload('A', b)),
                ("peer", &|b| workload('B', b)),
            ],
        );
        assert_eq!(
            order.into_inner(),
            [('A', 7), ('B', 7), ('B', 7), ('A', 7), ('A', 7), ('B', 7)]
        );
    }

    #[test]
    fn median_keeps_timer_precision_and_range_keeps_the_outlier() {
        let times = [99, 1, 6, 3].map(Duration::from_millis);
        assert_eq!(
            summary(&times),
            (times[1], Duration::from_micros(4500), times[0])
        );
    }

    #[test]
    fn smoke_mode_filters_cases_and_runs_each_peer_once() {
        let options = Options::try_parse_from([
            "bench",
            "xor",
            "present",
            "--peers-only",
            "--test",
            "--rounds",
            "7",
            "--repeat",
            "3",
        ])
        .unwrap();
        let mut runner = Runner {
            options,
            matched: 0,
        };
        let calls = RefCell::new(Vec::new());
        let implementations: &[Implementation<'_>] = &[
            ("ref", &|b| b.bench_local(|| calls.borrow_mut().push('A'))),
            ("peer", &|b| b.bench_local(|| calls.borrow_mut().push('B'))),
        ];
        runner.case("xor/present/local", 100, |_| panic!("local workload"));
        runner.compare("xor/present/strategies", 100, implementations);
        for name in ["xor/absent", "bloom/present", "xor/present"] {
            runner.compare_peers(name, 100, implementations);
        }
        assert_eq!(runner.matched, 1);
        assert_eq!(calls.into_inner(), ['A', 'B']);
    }

    #[test]
    fn listing_matches_exact_names_without_constructing_fixtures() {
        let options = Options::try_parse_from(["bench", "query/1", "--exact", "--list"]).unwrap();
        let mut runner = Runner {
            options,
            matched: 0,
        };
        for name in ["query/1", "query/10", "other/query/1"] {
            runner.case(name, 100, |_| panic!("listing must not execute workloads"));
        }
        assert_eq!(runner.matched, 1);
    }
}
