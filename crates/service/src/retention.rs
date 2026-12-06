//! How far back data is kept: from midnight UTC, `RETENTION_DAYS` days before today.

use chrono::{DateTime, Duration, Utc};

/// The oldest moment kept (epoch seconds), `days` days before `now`'s date, at midnight UTC.
#[must_use]
pub fn kept_from(now: f64, days: i64) -> i64 {
    #[allow(clippy::cast_possible_truncation, reason = "epoch seconds")]
    let today = DateTime::<Utc>::from_timestamp(now as i64, 0).unwrap_or_default();
    (today - Duration::days(days))
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .map_or(0, |t| t.and_utc().timestamp())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn midnight_utc_days_before() {
        // 2026-12-06T15:30:00Z, 30 days -> 2026-11-06T00:00:00Z
        assert_eq!(kept_from(1_796_571_000.0, 30), 1_793_923_200);
    }
}
