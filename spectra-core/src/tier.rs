//! How current a query result is, and which part of the asked window it covers.
//!
//! Spectra keeps data in three tiers with different promises: counters (live within about a
//! second), events (rows queryable within seconds, kept 2 to 90 days) and the warehouse
//! (sealed whole UTC days). Every query result carries a [`Freshness`] that says how current
//! its tier is, and a [`Coverage`] that says which part of the requested window it answers,
//! so a reader can tell "no data" from "not sealed yet" from "before retention".
//!
//! # Examples
//!
//! ```
//! use chrono::{Duration, TimeZone, Utc};
//! use spectra_core::{Coverage, CoverageGap, TimeRange};
//!
//! let now = Utc.with_ymd_and_hms(2026, 11, 22, 12, 0, 0).unwrap();
//! let asked = TimeRange::new(now - Duration::days(45), now);
//! // An events table kept for 30 days answers only the last 30 of the 45 asked.
//! let coverage = Coverage::for_events(asked, Some(30), now);
//! assert_eq!(coverage.covered.start, now - Duration::days(30));
//! assert!(matches!(coverage.gaps[0], CoverageGap::BeforeRetention { .. }));
//! ```

use chrono::{DateTime, Duration, NaiveDate, Utc};
use serde::{Deserialize, Serialize};

/// How current the data behind a result is, per tier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tier", rename_all = "snake_case")]
pub enum Freshness {
    /// Counters: answered from the hot store.
    Live {
        /// When the answer was read.
        as_of: DateTime<Utc>,
    },
    /// Events: the newest row the store has for this table, and when that was read.
    Ingested {
        /// Newest row timestamp, `None` when the table has never been written.
        newest_row: Option<DateTime<Utc>>,
        /// When the answer was read.
        as_of: DateTime<Utc>,
    },
    /// Warehouse: every day up to and including `through` is sealed.
    Sealed {
        /// Last sealed day, `None` when nothing is sealed yet.
        through: Option<NaiveDate>,
        /// Earliest time the next day can be sealed.
        next_seal_after: DateTime<Utc>,
    },
}

/// A time window, start and end inclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeRange {
    /// Inclusive start.
    pub start: DateTime<Utc>,
    /// Inclusive end.
    pub end: DateTime<Utc>,
}

impl TimeRange {
    /// Creates a range from `start` to `end`.
    #[must_use]
    pub fn new(start: DateTime<Utc>, end: DateTime<Utc>) -> Self {
        Self { start, end }
    }

    /// The range from the first instant of `first` to the last instant of `last` (UTC).
    #[must_use]
    pub fn whole_days(first: NaiveDate, last: NaiveDate) -> Self {
        Self {
            start: day_start(first),
            end: day_start(last) + Duration::days(1) - Duration::milliseconds(1),
        }
    }
}

/// Midnight UTC at the start of `day`.
#[must_use]
pub fn day_start(day: NaiveDate) -> DateTime<Utc> {
    day.and_time(chrono::NaiveTime::MIN).and_utc()
}

/// Why a sealed day isn't in the warehouse yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SealBlockReason {
    /// An export bucket for the day hasn't arrived.
    MissingBucket,
    /// The seal job failed for the day.
    SealFailed,
}

/// One part of a requested window that a result doesn't answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CoverageGap {
    /// Asked for time before the tier keeps data.
    BeforeRetention {
        /// The tier keeps data from this instant on.
        until: DateTime<Utc>,
    },
    /// Warehouse only: days that have closed but aren't sealed yet, including today.
    NotSealedYet {
        /// The unsealed days, oldest first.
        days: Vec<NaiveDate>,
    },
    /// Warehouse only: a seal failed or is blocked on a missing export bucket.
    SealBlocked {
        /// The blocked day.
        day: NaiveDate,
        /// Why it is blocked.
        reason: SealBlockReason,
    },
    /// Warehouse only: sealed as partial.
    Partial {
        /// The partial day.
        day: NaiveDate,
        /// Buckets the shard holds.
        buckets: u16,
        /// Buckets a complete day has.
        expected: u16,
    },
}

/// Which part of the requested window a result answers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Coverage {
    /// The window the query asked for.
    pub requested: TimeRange,
    /// The part of it the answer covers.
    pub covered: TimeRange,
    /// Parts it doesn't cover, and why.
    pub gaps: Vec<CoverageGap>,
}

impl Coverage {
    /// Coverage that answers the whole requested window.
    #[must_use]
    pub fn full(requested: TimeRange) -> Self {
        Self {
            requested,
            covered: requested,
            gaps: Vec::new(),
        }
    }

    /// True when any gap says a day isn't sealed yet.
    #[must_use]
    pub fn has_unsealed(&self) -> bool {
        self.gaps
            .iter()
            .any(|g| matches!(g, CoverageGap::NotSealedYet { .. }))
    }

    /// Coverage for an events-tier read of `requested`, for a table kept `retention_days`.
    ///
    /// Time before `now - retention_days` comes back as a [`CoverageGap::BeforeRetention`].
    /// With no retention, the whole window is covered.
    #[must_use]
    pub fn for_events(
        requested: TimeRange,
        retention_days: Option<u32>,
        now: DateTime<Utc>,
    ) -> Self {
        let Some(days) = retention_days else {
            return Self::full(requested);
        };
        let kept_from = now - Duration::days(i64::from(days));
        if requested.start >= kept_from {
            return Self::full(requested);
        }
        let start = kept_from.min(requested.end);
        Self {
            requested,
            covered: TimeRange::new(start, requested.end),
            gaps: vec![CoverageGap::BeforeRetention { until: kept_from }],
        }
    }

    /// Coverage for a warehouse read of whole days `first..=last`, given the sealed days.
    ///
    /// Every requested day without a shard comes back in one
    /// [`CoverageGap::NotSealedYet`]. `covered` spans the sealed days, or is empty
    /// (`start == end == requested.start`) when none are sealed.
    #[must_use]
    pub fn for_days(
        first: NaiveDate,
        last: NaiveDate,
        is_sealed: impl Fn(NaiveDate) -> bool,
    ) -> Self {
        let requested = TimeRange::whole_days(first, last);
        let mut unsealed = Vec::new();
        let mut sealed_first = None;
        let mut sealed_last = None;
        for day in first.iter_days().take_while(|d| *d <= last) {
            if is_sealed(day) {
                sealed_first.get_or_insert(day);
                sealed_last = Some(day);
            } else {
                unsealed.push(day);
            }
        }
        let covered = match (sealed_first, sealed_last) {
            (Some(a), Some(b)) => TimeRange::whole_days(a, b),
            _ => TimeRange::new(requested.start, requested.start),
        };
        let gaps = if unsealed.is_empty() {
            Vec::new()
        } else {
            vec![CoverageGap::NotSealedYet { days: unsealed }]
        };
        Self {
            requested,
            covered,
            gaps,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 22, 12, 0, 0).unwrap()
    }

    fn d(day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 11, day).unwrap()
    }

    #[test]
    fn events_inside_retention_is_full() {
        let asked = TimeRange::new(now() - Duration::days(3), now());
        assert_eq!(
            Coverage::for_events(asked, Some(30), now()),
            Coverage::full(asked)
        );
        assert_eq!(
            Coverage::for_events(asked, None, now()),
            Coverage::full(asked)
        );
    }

    #[test]
    fn events_wholly_before_retention_covers_nothing() {
        let asked = TimeRange::new(now() - Duration::days(60), now() - Duration::days(50));
        let c = Coverage::for_events(asked, Some(30), now());
        assert_eq!(c.covered.start, c.covered.end);
        assert_eq!(c.gaps.len(), 1);
    }

    #[test]
    fn days_report_unsealed_and_covered_span() {
        let c = Coverage::for_days(d(18), d(22), |day| day <= d(20));
        assert_eq!(c.covered, TimeRange::whole_days(d(18), d(20)));
        assert!(c.has_unsealed());
        assert_eq!(
            c.gaps,
            vec![CoverageGap::NotSealedYet {
                days: vec![d(21), d(22)]
            }]
        );
    }

    #[test]
    fn days_none_sealed_is_empty_cover() {
        let c = Coverage::for_days(d(21), d(22), |_| false);
        assert_eq!(c.covered.start, c.covered.end);
        assert!(c.has_unsealed());
    }

    #[test]
    fn freshness_and_gaps_round_trip_json() {
        let values = vec![
            Freshness::Live { as_of: now() },
            Freshness::Ingested {
                newest_row: None,
                as_of: now(),
            },
            Freshness::Sealed {
                through: Some(d(21)),
                next_seal_after: now(),
            },
        ];
        let json = serde_json::to_string(&values).unwrap();
        let back: Vec<Freshness> = serde_json::from_str(&json).unwrap();
        assert_eq!(back, values);
        let gaps = vec![
            CoverageGap::BeforeRetention { until: now() },
            CoverageGap::SealBlocked {
                day: d(20),
                reason: SealBlockReason::MissingBucket,
            },
            CoverageGap::Partial {
                day: d(19),
                buckets: 23,
                expected: 24,
            },
        ];
        let json = serde_json::to_string(&gaps).unwrap();
        assert_eq!(
            serde_json::from_str::<Vec<CoverageGap>>(&json).unwrap(),
            gaps
        );
    }
}
