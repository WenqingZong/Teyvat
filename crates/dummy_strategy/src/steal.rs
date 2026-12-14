//! The host's CPU steal time, read from `/proc/stat` so a latency report can say whether the
//! hypervisor took the CPUs away or the code itself was slow.

use std::fs::read_to_string;

/// The aggregate `cpu` line of `/proc/stat`, in USER_HZ ticks: the time the hypervisor stole and
/// the total time accounted for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct CpuTimes {
    stolen_ticks: u64,
    total_ticks: u64,
}

impl CpuTimes {
    /// The share of all CPUs' time stolen between `previous` and `self`, as a percentage.
    fn stolen_percent_since(self, previous: Self) -> f32 {
        let total_ticks = self
            .total_ticks
            .checked_sub(previous.total_ticks)
            .expect("the CPU time counters never go backwards");
        let stolen_ticks = self
            .stolen_ticks
            .checked_sub(previous.stolen_ticks)
            .expect("the CPU time counters never go backwards");
        // Two readings within the same 10 ms tick have no CPU time between them. A window is at
        // least a second long, so this only happens in tests; dividing would produce a NaN.
        if total_ticks == 0 {
            return 0.0;
        }
        stolen_ticks as f32 / total_ticks as f32 * 100.0
    }
}

/// Remembers the previous `/proc/stat` reading and turns the next one into the share of all CPUs'
/// time stolen during the interval between them, the number `top` prints as `%st`.
pub struct StealTime {
    previous: CpuTimes,
}

impl StealTime {
    /// Reads `/proc/stat` now; the first [`Self::take`] reports the share since this reading.
    pub fn new() -> Self {
        Self {
            previous: read_cpu_times(),
        }
    }

    /// The percentage of all CPUs' time stolen since the previous call (or [`Self::new`]).
    pub fn take(&mut self) -> f32 {
        let current = read_cpu_times();
        let previous = std::mem::replace(&mut self.previous, current);
        current.stolen_percent_since(previous)
    }
}

impl Default for StealTime {
    fn default() -> Self {
        Self::new()
    }
}

fn read_cpu_times() -> CpuTimes {
    let proc_stat = read_to_string("/proc/stat").expect("/proc/stat is readable on Linux");
    parse_cpu_times(&proc_stat)
}

/// The first line of `/proc/stat` is the aggregate `cpu` line: user, nice, system, idle, iowait,
/// irq, softirq, steal, guest, guest_nice. `guest` is already included in `user`, so the total is
/// the first eight fields; steal is the eighth.
fn parse_cpu_times(proc_stat: &str) -> CpuTimes {
    let line = proc_stat
        .lines()
        .find(|line| line.starts_with("cpu "))
        .expect("/proc/stat has an aggregate cpu line");
    let fields: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .map(|field| {
            field
                .parse()
                .expect("the aggregate cpu line holds only numbers")
        })
        .collect();
    let accounted = fields
        .get(..8)
        .expect("/proc/stat reports the steal and guest fields");
    CpuTimes {
        stolen_ticks: accounted[7],
        total_ticks: accounted.iter().sum(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A one-CPU `/proc/stat` with 500 of 1000 ticks stolen, followed by the other counters.
    const PROC_STAT: &str = "cpu  100 0 100 250 50 0 0 500 0 0
cpu0 100 0 100 250 50 0 0 500 0 0
intr 123 0 0 0
ctxt 456
";

    #[test]
    fn the_cpu_line_is_parsed_without_guest_time() {
        assert_eq!(
            CpuTimes {
                stolen_ticks: 500,
                total_ticks: 1_000
            },
            parse_cpu_times(PROC_STAT)
        );
    }

    #[test]
    fn the_steal_share_is_the_difference_since_the_previous_reading() {
        let previous = CpuTimes {
            stolen_ticks: 100,
            total_ticks: 400,
        };
        let current = CpuTimes {
            stolen_ticks: 250,
            total_ticks: 1_400,
        };
        let percent = current.stolen_percent_since(previous);
        assert!((percent - 15.0).abs() < 0.001, "{percent}");
        assert_eq!(0.0, current.stolen_percent_since(current));
    }
}
