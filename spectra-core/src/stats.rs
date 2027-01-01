//! Per-table volume and freshness, kept up to date by the write path.
//!
//! The catalog shows volume and freshness for every table and metric at once, so it can't
//! run a query per row. Instead the persist queue keeps one [`TableStats`] row per table or
//! metric, bumped after each batch it writes (a counter bump and a max, with no read). The
//! catalog reads every row in one [`TableStatsStore::list`] call, and
//! [`crate::Freshness`] on a query result comes from the same row, so the two never
//! disagree.
//!
//! [`InMemoryTableStats`] is the default store, which [`crate::SpectraRouter`] installs.
//!
//! # Examples
//!
//! ```
//! use chrono::{Duration, Utc};
//! use spectra_core::{InMemoryTableStats, StatsDelta, TableStatsStore};
//!
//! # async fn demo() -> spectra_core::Result<()> {
//! let store = InMemoryTableStats::new();
//! let now = Utc::now();
//! store
//!     .record_batch(&[StatsDelta::new("checkout_event", 3, now - Duration::seconds(2), now)], now)
//!     .await?;
//! let stats = store.get("checkout_event", now).await?.expect("written");
//! assert_eq!(stats.rows_24h, 3);
//! assert_eq!(stats.newest_row, Some(now));
//! # Ok(())
//! # }
//! ```

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::storage::StorageStats;

/// Volume and freshness for one table or metric, as the catalog shows it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableStats {
    /// Table or metric name.
    pub table: String,
    /// Newest row (or point) timestamp written, `None` when never written.
    pub newest_row: Option<DateTime<Utc>>,
    /// Oldest row timestamp written, `None` when never written.
    pub first_row: Option<DateTime<Utc>>,
    /// Rows written in the last 24 hours, by write time.
    pub rows_24h: u64,
    /// Rows written per minute, averaged over the last hour.
    pub points_per_min: f64,
    /// When the row last changed.
    pub updated_at: DateTime<Utc>,
}

/// What one write batch did to one table or metric.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatsDelta {
    /// Table or metric name.
    pub table: String,
    /// Rows (or points) the batch wrote.
    pub rows: u64,
    /// Oldest row timestamp in the batch.
    pub oldest: DateTime<Utc>,
    /// Newest row timestamp in the batch.
    pub newest: DateTime<Utc>,
}

impl StatsDelta {
    /// Creates a delta for `rows` rows of `table` with timestamps in `oldest..=newest`.
    #[must_use]
    pub fn new(
        table: impl Into<String>,
        rows: u64,
        oldest: DateTime<Utc>,
        newest: DateTime<Utc>,
    ) -> Self {
        Self {
            table: table.into(),
            rows,
            oldest,
            newest,
        }
    }

    /// Folds one row at `ts` into a per-table delta map, for building a batch's deltas.
    pub fn fold(deltas: &mut HashMap<String, Self>, table: &str, ts: DateTime<Utc>) {
        deltas
            .entry(table.to_string())
            .and_modify(|d| {
                d.rows += 1;
                d.oldest = d.oldest.min(ts);
                d.newest = d.newest.max(ts);
            })
            .or_insert_with(|| Self::new(table, 1, ts, ts));
    }
}

/// Where per-table stats live. The persist queue writes; the catalog and query results read.
#[async_trait]
pub trait TableStatsStore: Send + Sync {
    /// Applies one write batch's deltas, written at `at`.
    async fn record_batch(&self, deltas: &[StatsDelta], at: DateTime<Utc>) -> Result<()>;

    /// Reads one table's stats as of `now`, `None` when the table has no row.
    async fn get(&self, table: &str, now: DateTime<Utc>) -> Result<Option<TableStats>>;

    /// Reads every table's stats as of `now`, sorted by table name. One call for the catalog.
    async fn list(&self, now: DateTime<Utc>) -> Result<Vec<TableStats>>;

    /// First-boot backfill: seeds `table` from one count of its store, when it has no row yet.
    ///
    /// Sets `first_row` and `newest_row` from `stats`; the 24-hour count starts from zero.
    /// Returns `true` when it seeded a row. An empty store seeds nothing, so a table or metric
    /// never written keeps no `first_row`.
    async fn seed(&self, table: &str, stats: &StorageStats, at: DateTime<Utc>) -> Result<bool>;
}

/// Shared handle to a stats store.
pub type SharedTableStats = Arc<dyn TableStatsStore>;

const HOURS: usize = 24;
const MINUTES: usize = 60;

#[derive(Debug, Clone)]
struct Entry {
    first_row: Option<DateTime<Utc>>,
    newest_row: Option<DateTime<Utc>>,
    hours: [(i64, u64); HOURS],
    minutes: [(i64, u64); MINUTES],
    updated_at: DateTime<Utc>,
}

impl Entry {
    fn new(at: DateTime<Utc>) -> Self {
        Self {
            first_row: None,
            newest_row: None,
            hours: [(i64::MIN, 0); HOURS],
            minutes: [(i64::MIN, 0); MINUTES],
            updated_at: at,
        }
    }

    fn bump(ring: &mut [(i64, u64)], index: i64, rows: u64) {
        let slot = &mut ring[index.rem_euclid(ring.len() as i64) as usize];
        if slot.0 == index {
            slot.1 += rows;
        } else {
            *slot = (index, rows);
        }
    }

    fn window_sum(ring: &[(i64, u64)], now_index: i64) -> u64 {
        let oldest = now_index - ring.len() as i64 + 1;
        ring.iter()
            .filter(|(i, _)| (oldest..=now_index).contains(i))
            .map(|(_, n)| n)
            .sum()
    }

    fn stats(&self, table: &str, now: DateTime<Utc>) -> TableStats {
        let secs = now.timestamp();
        TableStats {
            table: table.to_string(),
            newest_row: self.newest_row,
            first_row: self.first_row,
            rows_24h: Self::window_sum(&self.hours, secs.div_euclid(3600)),
            points_per_min: Self::window_sum(&self.minutes, secs.div_euclid(60)) as f64
                / MINUTES as f64,
            updated_at: self.updated_at,
        }
    }
}

/// In-process [`TableStatsStore`]: hourly and per-minute ring buckets per table.
///
/// Holds nothing across restarts; the first-boot backfill ([`TableStatsStore::seed`])
/// restores `first_row` and `newest_row`.
#[derive(Debug, Default)]
pub struct InMemoryTableStats {
    tables: Mutex<HashMap<String, Entry>>,
}

impl InMemoryTableStats {
    /// Creates an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl TableStatsStore for InMemoryTableStats {
    async fn record_batch(&self, deltas: &[StatsDelta], at: DateTime<Utc>) -> Result<()> {
        let mut tables = self.tables.lock();
        let secs = at.timestamp();
        for d in deltas.iter().filter(|d| d.rows > 0) {
            let e = tables
                .entry(d.table.clone())
                .or_insert_with(|| Entry::new(at));
            e.first_row = Some(e.first_row.map_or(d.oldest, |f| f.min(d.oldest)));
            e.newest_row = Some(e.newest_row.map_or(d.newest, |n| n.max(d.newest)));
            Entry::bump(&mut e.hours, secs.div_euclid(3600), d.rows);
            Entry::bump(&mut e.minutes, secs.div_euclid(60), d.rows);
            e.updated_at = at;
        }
        Ok(())
    }

    async fn get(&self, table: &str, now: DateTime<Utc>) -> Result<Option<TableStats>> {
        Ok(self.tables.lock().get(table).map(|e| e.stats(table, now)))
    }

    async fn list(&self, now: DateTime<Utc>) -> Result<Vec<TableStats>> {
        let mut out: Vec<TableStats> = self
            .tables
            .lock()
            .iter()
            .map(|(t, e)| e.stats(t, now))
            .collect();
        out.sort_by(|a, b| a.table.cmp(&b.table));
        Ok(out)
    }

    async fn seed(&self, table: &str, stats: &StorageStats, at: DateTime<Utc>) -> Result<bool> {
        if stats.rows == 0 {
            return Ok(false);
        }
        let mut tables = self.tables.lock();
        if tables.contains_key(table) {
            return Ok(false);
        }
        let mut e = Entry::new(at);
        e.first_row = stats.first_ts;
        e.newest_row = stats.last_ts;
        tables.insert(table.to_string(), e);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Duration, TimeZone};

    fn t0() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 22, 12, 0, 0).unwrap()
    }

    #[tokio::test]
    async fn batch_bumps_counts_and_keeps_min_max() {
        let s = InMemoryTableStats::new();
        let a = t0() - Duration::minutes(5);
        s.record_batch(&[StatsDelta::new("t", 2, a, t0())], t0())
            .await
            .unwrap();
        s.record_batch(&[StatsDelta::new("t", 4, a - Duration::hours(1), a)], t0())
            .await
            .unwrap();
        let st = s.get("t", t0()).await.unwrap().unwrap();
        assert_eq!(st.rows_24h, 6);
        assert_eq!(st.first_row, Some(a - Duration::hours(1)));
        assert_eq!(
            st.newest_row,
            Some(t0()),
            "an older batch never moves newest back"
        );
        assert!((st.points_per_min - 0.1).abs() < 1e-9);
    }

    #[tokio::test]
    async fn counts_roll_out_after_a_day_and_an_hour() {
        let s = InMemoryTableStats::new();
        s.record_batch(&[StatsDelta::new("t", 5, t0(), t0())], t0())
            .await
            .unwrap();
        let later = t0() + Duration::minutes(61);
        let st = s.get("t", later).await.unwrap().unwrap();
        assert_eq!(st.rows_24h, 5);
        assert_eq!(st.points_per_min, 0.0);
        let next_day = t0() + Duration::hours(24);
        assert_eq!(s.get("t", next_day).await.unwrap().unwrap().rows_24h, 0);
        // A bucket reused a day later starts from zero.
        s.record_batch(&[StatsDelta::new("t", 1, next_day, next_day)], next_day)
            .await
            .unwrap();
        assert_eq!(s.get("t", next_day).await.unwrap().unwrap().rows_24h, 1);
    }

    #[tokio::test]
    async fn seed_only_fills_missing_non_empty_rows() {
        let s = InMemoryTableStats::new();
        let empty = StorageStats::default();
        assert!(!s.seed("never", &empty, t0()).await.unwrap());
        assert!(s.get("never", t0()).await.unwrap().is_none());
        let full = StorageStats {
            rows: 10,
            first_ts: Some(t0() - Duration::days(3)),
            last_ts: Some(t0()),
        };
        assert!(s.seed("t", &full, t0()).await.unwrap());
        assert!(!s.seed("t", &full, t0()).await.unwrap(), "seeds once");
        let st = s.get("t", t0()).await.unwrap().unwrap();
        assert_eq!(st.first_row, full.first_ts);
        assert_eq!(st.rows_24h, 0);
    }

    #[tokio::test]
    async fn list_is_sorted_and_skips_empty_deltas() {
        let s = InMemoryTableStats::new();
        s.record_batch(
            &[
                StatsDelta::new("b", 1, t0(), t0()),
                StatsDelta::new("a", 1, t0(), t0()),
                StatsDelta::new("z", 0, t0(), t0()),
            ],
            t0(),
        )
        .await
        .unwrap();
        let names: Vec<String> = s
            .list(t0())
            .await
            .unwrap()
            .into_iter()
            .map(|s| s.table)
            .collect();
        assert_eq!(names, vec!["a", "b"]);
    }

    #[test]
    fn fold_tracks_count_and_range() {
        let mut m = HashMap::new();
        StatsDelta::fold(&mut m, "t", t0());
        StatsDelta::fold(&mut m, "t", t0() - Duration::seconds(9));
        let d = &m["t"];
        assert_eq!(
            (d.rows, d.oldest, d.newest),
            (2, t0() - Duration::seconds(9), t0())
        );
    }
}
