//! Exchange-agnostic order rate limiting for Hot Core 1.
//!
//! Each venue market slice (`Exchange` + `UnderlyingType`) owns one [`MarketOrderRateLimiter`]
//! holding its fixed-window buckets and the per-operation bucket costs (`Place`, `Amend`,
//! `Cancel`). Operations check every required bucket before consuming any of them so a rejection
//! never leaks quota across sibling windows and `retry_after` is the latest reset instant across
//! all exhausted buckets.

use std::collections::HashMap;
use std::time::Instant;

use crate::order_request::RequestKind;
use crate::protocol::VenueMarketKey;
use layline::rate_limit::{FixedWindow, RequestWeight};

/// One rate-limit bucket consumed by an order command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BucketCost {
    pub bucket_index: usize,
    pub weight: RequestWeight,
}

/// Multi-window fixed-window rate limiter for one `(Exchange, UnderlyingType)` market slice.
pub struct MarketOrderRateLimiter {
    buckets: Vec<FixedWindow>,
    place_costs: Vec<BucketCost>,
    amend_costs: Vec<BucketCost>,
    cancel_costs: Vec<BucketCost>,
}

impl MarketOrderRateLimiter {
    /// Validates every bucket index, rejects duplicate bucket references inside one operation's
    /// cost list, and confirms every weight fits inside its bucket's discounted capacity.
    pub fn new(
        buckets: Vec<FixedWindow>,
        place_costs: Vec<BucketCost>,
        amend_costs: Vec<BucketCost>,
        cancel_costs: Vec<BucketCost>,
    ) -> Self {
        validate_costs(&buckets, &place_costs);
        validate_costs(&buckets, &amend_costs);
        validate_costs(&buckets, &cancel_costs);
        Self {
            buckets,
            place_costs,
            amend_costs,
            cancel_costs,
        }
    }

    /// Atomically checks and reserves every bucket required by `kind` at `now`.
    ///
    /// On failure, no bucket is mutated and `Err(retry_after)` carries the earliest `Instant` at
    /// which every exhausted bucket has reset.
    pub fn try_acquire_at(&mut self, kind: RequestKind, now: Instant) -> Result<(), Instant> {
        let costs = match kind {
            RequestKind::Place => &self.place_costs,
            RequestKind::Amend => &self.amend_costs,
            RequestKind::Cancel => &self.cancel_costs,
        };
        let mut retry_after_option: Option<Instant> = None;
        for cost in costs {
            if let Err(earliest) = self.buckets[cost.bucket_index].check_at(now, cost.weight) {
                retry_after_option = Some(match retry_after_option {
                    Some(current) => current.max(earliest),
                    None => earliest,
                });
            }
        }
        if let Some(retry_after) = retry_after_option {
            return Err(retry_after);
        }
        for cost in costs {
            self.buckets[cost.bucket_index]
                .try_acquire_mut_at(now, cost.weight)
                .expect("every distinct bucket passed check_at at the same instant");
        }
        Ok(())
    }
}

fn validate_costs(buckets: &[FixedWindow], costs: &[BucketCost]) {
    let bucket_count = buckets.len();
    for (position, cost) in costs.iter().enumerate() {
        let bucket_index = cost.bucket_index;
        assert!(
            bucket_index < bucket_count,
            "rate limit bucket index {bucket_index} is out of bounds for {bucket_count} buckets"
        );
        assert!(
            !costs[..position]
                .iter()
                .any(|previous| previous.bucket_index == bucket_index),
            "duplicate rate limit bucket index {bucket_index} in one operation cost list"
        );
        let weight = cost.weight;
        let capacity = buckets[bucket_index].capacity();
        assert!(
            weight <= capacity,
            "rate limit weight {weight} exceeds bucket {bucket_index} capacity {capacity}"
        );
    }
}

/// Collection of order rate limiters keyed by [`VenueMarketKey`] on Hot Core 1.
#[derive(Default)]
pub struct OrderRateLimiters {
    by_market: HashMap<VenueMarketKey, MarketOrderRateLimiter>,
}

impl OrderRateLimiters {
    pub fn new(by_market: HashMap<VenueMarketKey, MarketOrderRateLimiter>) -> Self {
        Self { by_market }
    }

    pub fn contains(&self, venue_market_key: VenueMarketKey) -> bool {
        self.by_market.contains_key(&venue_market_key)
    }

    pub fn try_acquire(
        &mut self,
        venue_market_key: VenueMarketKey,
        kind: RequestKind,
    ) -> Result<(), Instant> {
        self.try_acquire_at(venue_market_key, kind, Instant::now())
    }

    pub fn try_acquire_at(
        &mut self,
        venue_market_key: VenueMarketKey,
        kind: RequestKind,
        now: Instant,
    ) -> Result<(), Instant> {
        let limiter = self
            .by_market
            .get_mut(&venue_market_key)
            .expect("every ready execution market has an order rate limiter configured at startup");
        limiter.try_acquire_at(kind, now)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use layline::types::{Exchange, UnderlyingType};

    const SHORT_WINDOW: Duration = Duration::from_secs(10);
    const LONG_WINDOW: Duration = Duration::from_secs(60);

    fn weight(value: u32) -> RequestWeight {
        RequestWeight::new(value).expect("test weight is nonzero")
    }

    fn spot_market() -> VenueMarketKey {
        VenueMarketKey {
            exchange: Exchange::Binance,
            underlying_type: UnderlyingType::Spot,
        }
    }

    #[test]
    fn multi_bucket_rejection_leaks_no_quota_and_reports_latest_reset() {
        let start = Instant::now();
        // Bucket 0: effective capacity 2 (documented 3 -> 95% = 2), resets at start + 10s.
        // Bucket 1: effective capacity 3 (documented 4 -> 95% = 3), resets at start + 60s.
        // Bucket 2: cancel-only bucket, effective capacity 2, resets at start + 60s.
        let mut limiter = MarketOrderRateLimiter::new(
            vec![
                FixedWindow::with_next_reset(weight(3), SHORT_WINDOW, start + SHORT_WINDOW),
                FixedWindow::with_next_reset(weight(4), LONG_WINDOW, start + LONG_WINDOW),
                FixedWindow::with_next_reset(weight(3), LONG_WINDOW, start + LONG_WINDOW),
            ],
            vec![
                BucketCost {
                    bucket_index: 0,
                    weight: weight(1),
                },
                BucketCost {
                    bucket_index: 1,
                    weight: weight(1),
                },
            ],
            vec![BucketCost {
                bucket_index: 1,
                weight: weight(1),
            }],
            vec![BucketCost {
                bucket_index: 2,
                weight: weight(1),
            }],
        );

        // Two places fill bucket 0 (2/2) and spend 2/3 of bucket 1.
        assert_eq!(Ok(()), limiter.try_acquire_at(RequestKind::Place, start));
        assert_eq!(Ok(()), limiter.try_acquire_at(RequestKind::Place, start));

        // Third place is rejected by bucket 0 and must NOT deduct bucket 1.
        assert_eq!(
            Err(start + SHORT_WINDOW),
            limiter.try_acquire_at(RequestKind::Place, start)
        );
        // Cancel uses bucket 2, completely unaffected by exhausted Place quota.
        assert_eq!(Ok(()), limiter.try_acquire_at(RequestKind::Cancel, start));
        // Amend proves bucket 1 still has its 3rd slot untouched!
        assert_eq!(Ok(()), limiter.try_acquire_at(RequestKind::Amend, start));

        // Now BOTH bucket 0 (resets at +10s) and bucket 1 (resets at +60s) are full.
        // Place must report the LATER reset (+60s), not +10s.
        assert_eq!(
            Err(start + LONG_WINDOW),
            limiter.try_acquire_at(RequestKind::Place, start)
        );
        // Still rejected 1 ns before the long window resets, accepted right at the boundary.
        assert_eq!(
            Err(start + LONG_WINDOW),
            limiter.try_acquire_at(
                RequestKind::Place,
                start + LONG_WINDOW - Duration::from_nanos(1)
            )
        );
        assert_eq!(
            Ok(()),
            limiter.try_acquire_at(RequestKind::Place, start + LONG_WINDOW)
        );
    }

    #[test]
    fn order_rate_limiters_routes_by_market_and_reports_membership() {
        let start = Instant::now();
        let market = spot_market();
        let limiter = MarketOrderRateLimiter::new(
            vec![FixedWindow::with_next_reset(
                weight(1),
                SHORT_WINDOW,
                start + SHORT_WINDOW,
            )],
            vec![BucketCost {
                bucket_index: 0,
                weight: weight(1),
            }],
            vec![],
            vec![],
        );
        let mut limiters = OrderRateLimiters::new(HashMap::from([(market, limiter)]));
        assert!(limiters.contains(market));
        assert!(!limiters.contains(VenueMarketKey {
            exchange: Exchange::Okx,
            underlying_type: UnderlyingType::Perpetual,
        }));
        assert_eq!(
            Ok(()),
            limiters.try_acquire_at(market, RequestKind::Place, start)
        );
        assert_eq!(
            Err(start + SHORT_WINDOW),
            limiters.try_acquire_at(market, RequestKind::Place, start)
        );
    }

    #[test]
    #[should_panic(expected = "out of bounds")]
    fn out_of_bounds_bucket_index_panics() {
        let start = Instant::now();
        MarketOrderRateLimiter::new(
            vec![FixedWindow::with_next_reset(
                weight(1),
                SHORT_WINDOW,
                start + SHORT_WINDOW,
            )],
            vec![BucketCost {
                bucket_index: 1,
                weight: weight(1),
            }],
            vec![],
            vec![],
        );
    }

    #[test]
    #[should_panic(expected = "duplicate rate limit bucket index")]
    fn duplicate_bucket_index_in_one_operation_panics() {
        let start = Instant::now();
        MarketOrderRateLimiter::new(
            vec![FixedWindow::with_next_reset(
                weight(10),
                SHORT_WINDOW,
                start + SHORT_WINDOW,
            )],
            vec![
                BucketCost {
                    bucket_index: 0,
                    weight: weight(1),
                },
                BucketCost {
                    bucket_index: 0,
                    weight: weight(1),
                },
            ],
            vec![],
            vec![],
        );
    }

    #[test]
    #[should_panic(expected = "exceeds bucket 0 capacity")]
    fn weight_exceeding_bucket_capacity_panics() {
        let start = Instant::now();
        MarketOrderRateLimiter::new(
            vec![FixedWindow::with_next_reset(
                weight(1),
                SHORT_WINDOW,
                start + SHORT_WINDOW,
            )],
            vec![BucketCost {
                bucket_index: 0,
                weight: weight(2),
            }],
            vec![],
            vec![],
        );
    }

    #[test]
    #[should_panic(expected = "every ready execution market has an order rate limiter")]
    fn missing_market_rate_limiter_panics() {
        let mut limiters = OrderRateLimiters::default();
        let _ = limiters.try_acquire_at(spot_market(), RequestKind::Place, Instant::now());
    }
}
