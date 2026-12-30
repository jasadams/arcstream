use async_graphql::{Context, Enum, Object, SimpleObject};
use chrono::{DurationRound, NaiveDate, Utc};
use serde::Deserialize;
use std::sync::Arc;

use crate::db::flaredb_query::{parse_jsonl, FlareDBQuerier};
use crate::schema::query_stats::QueryStatsCollector;

#[derive(Enum, Copy, Clone, Eq, PartialEq)]
pub enum TimeRange {
    Day,
    Week,
    Month,
    Quarter,
}

impl TimeRange {
    fn window_seconds(self) -> i64 {
        match self {
            TimeRange::Day => 24 * 3_600,
            TimeRange::Week => 7 * 86_400,
            TimeRange::Month => 30 * 86_400,
            TimeRange::Quarter => 90 * 86_400,
        }
    }

    fn filter_bucket_seconds(self) -> i64 {
        match self {
            TimeRange::Day => 3_600,
            _ => 86_400,
        }
    }

    fn cutoff_timestamp(self) -> String {
        let raw = Utc::now() - chrono::Duration::seconds(self.window_seconds());
        let floored = raw
            .duration_trunc(chrono::Duration::seconds(self.filter_bucket_seconds()))
            .unwrap_or(raw);
        floored.format("%Y-%m-%d %H:%M:%S").to_string()
    }

    fn bucket_granularity(self) -> &'static str {
        match self {
            TimeRange::Day => "hour",
            TimeRange::Week => "day",
            TimeRange::Month => "day",
            TimeRange::Quarter => "week",
        }
    }

    fn events_time_column(self) -> &'static str {
        match self {
            TimeRange::Day => "event_hour",
            _ => "event_date",
        }
    }

    fn sessions_time_column(self) -> &'static str {
        match self {
            TimeRange::Day => "session_hour",
            _ => "session_date",
        }
    }

    fn query_limit(self) -> u32 {
        // Inclusive filter window: one more bucket than the window length so
        // the newest bucket is not dropped and totals use the same filter.
        (self.window_seconds() / self.filter_bucket_seconds() + 1) as u32
    }

    fn profiles_filter(self) -> String {
        format!("last_seen > '{}'", self.cutoff_timestamp())
    }

    fn events_filter(self) -> String {
        let cutoff = self.cutoff_timestamp();
        match self {
            TimeRange::Day => {
                let hour = &cutoff[..13];
                format!("event_hour >= '{hour}'")
            }
            _ => {
                let date = &cutoff[..10];
                format!("event_date >= '{date}'")
            }
        }
    }

    fn sessions_filter(self) -> String {
        let cutoff = self.cutoff_timestamp();
        match self {
            TimeRange::Day => {
                let hour = &cutoff[..13];
                format!("session_hour >= '{hour}'")
            }
            _ => {
                let date = &cutoff[..10];
                format!("session_date >= '{date}'")
            }
        }
    }
}

#[derive(SimpleObject, Clone)]
pub struct TimeSeriesPoint {
    pub bucket: String,
    pub value: f64,
}

#[derive(SimpleObject, Clone)]
pub struct GroupedTimeSeriesPoint {
    pub bucket: String,
    pub group: String,
    pub value: f64,
}

#[derive(SimpleObject, Deserialize)]
pub struct BreakdownRow {
    pub label: String,
    pub value: f64,
}

#[derive(SimpleObject)]
pub struct DashboardStats {
    pub total_users: u64,
    pub total_events: u64,
}

#[derive(SimpleObject)]
pub struct AnalyticsSummary {
    pub users: u64,
    pub sessions: u64,
    pub events: u64,
    pub avg_duration_sec: f64,
    pub events_per_session: f64,
}

#[derive(Default)]
pub struct StatsQuery;

#[Object]
impl StatsQuery {
    async fn dashboard_stats(&self, ctx: &Context<'_>) -> async_graphql::Result<DashboardStats> {
        let querier = ctx.data::<Arc<dyn FlareDBQuerier>>()?;

        let users_sql = "SELECT COUNT(*) AS total_users FROM profiles";
        let events_sql = "SELECT COUNT(*) AS total_events FROM events";
        let (users_result, events_result) = tokio::try_join!(
            querier.query_with_stats(users_sql),
            querier.query_with_stats(events_sql),
        )
        .map_err(async_graphql::Error::new)?;

        if let Ok(collector) = ctx.data::<Arc<QueryStatsCollector>>() {
            collector.push(&users_result);
            collector.push(&events_result);
        }

        #[derive(Deserialize)]
        struct UsersRow {
            total_users: u64,
        }
        #[derive(Deserialize)]
        struct EventsRow {
            total_events: u64,
        }

        let users: Vec<UsersRow> = parse_jsonl(&users_result.body);
        let events: Vec<EventsRow> = parse_jsonl(&events_result.body);

        Ok(DashboardStats {
            total_users: users.first().map(|r| r.total_users).unwrap_or(0),
            total_events: events.first().map(|r| r.total_events).unwrap_or(0),
        })
    }

    async fn analytics_summary(
        &self,
        ctx: &Context<'_>,
        range: TimeRange,
    ) -> async_graphql::Result<AnalyticsSummary> {
        let querier = ctx.data::<Arc<dyn FlareDBQuerier>>()?;
        let ef = range.events_filter();
        let sf = range.sessions_filter();

        let pf = range.profiles_filter();
        let users_sql = format!(
            "SELECT COUNT(*) AS users FROM profiles WHERE {pf}"
        );
        let sessions_sql = format!(
            "SELECT COUNT(*) AS sessions FROM sessions WHERE {sf}"
        );
        let events_sql = format!(
            "SELECT COUNT(*) AS events FROM events WHERE {ef}"
        );
        let avg_duration_sql = format!(
            "SELECT AVG(duration_sec) AS avg_duration_sec FROM sessions WHERE {sf} AND duration_sec > 0"
        );

        let (users_result, sessions_result, events_result, avg_duration_result) = tokio::try_join!(
            querier.query_with_stats(&users_sql),
            querier.query_with_stats(&sessions_sql),
            querier.query_with_stats(&events_sql),
            querier.query_with_stats(&avg_duration_sql),
        )
        .map_err(async_graphql::Error::new)?;

        if let Ok(collector) = ctx.data::<Arc<QueryStatsCollector>>() {
            collector.push(&users_result);
            collector.push(&sessions_result);
            collector.push(&events_result);
            collector.push(&avg_duration_result);
        }

        #[derive(Deserialize)]
        struct UsersRow {
            users: u64,
        }
        #[derive(Deserialize)]
        struct SessionsRow {
            sessions: u64,
        }
        #[derive(Deserialize)]
        struct EventsRow {
            events: u64,
        }
        #[derive(Deserialize)]
        struct AvgDurationRow {
            avg_duration_sec: f64,
        }

        let users: Vec<UsersRow> = parse_jsonl(&users_result.body);
        let sessions: Vec<SessionsRow> = parse_jsonl(&sessions_result.body);
        let events: Vec<EventsRow> = parse_jsonl(&events_result.body);
        let avg_duration: Vec<AvgDurationRow> = parse_jsonl(&avg_duration_result.body);

        let users_val = users.first().map(|r| r.users).unwrap_or(0);
        let sessions_val = sessions.first().map(|r| r.sessions).unwrap_or(0);
        let events_val = events.first().map(|r| r.events).unwrap_or(0);
        let avg_duration_val = avg_duration.first().map(|r| r.avg_duration_sec).unwrap_or(0.0);
        let events_per_session = if sessions_val == 0 {
            0.0
        } else {
            events_val as f64 / sessions_val as f64
        };

        Ok(AnalyticsSummary {
            users: users_val,
            sessions: sessions_val,
            events: events_val,
            avg_duration_sec: avg_duration_val,
            events_per_session,
        })
    }

    async fn events_over_time(
        &self,
        ctx: &Context<'_>,
        range: TimeRange,
    ) -> async_graphql::Result<Vec<GroupedTimeSeriesPoint>> {
        let querier = ctx.data::<Arc<dyn FlareDBQuerier>>()?;
        let filter = range.events_filter();
        let granularity = range.bucket_granularity();
        let time_col = range.events_time_column();

        // Room for every event_type in each bucket of the inclusive window.
        let limit = range.query_limit() * 20;
        let sql = format!(
            "SELECT {time_col} AS time_bucket, \
             event_type, \
             COUNT(*) AS value \
             FROM events \
             WHERE {filter} \
             GROUP BY time_bucket, event_type \
             ORDER BY time_bucket ASC, event_type ASC \
             LIMIT {limit}"
        );

        let result = querier.query_with_stats(&sql).await.map_err(async_graphql::Error::new)?;
        if let Ok(collector) = ctx.data::<Arc<QueryStatsCollector>>() {
            collector.push(&result);
        }

        #[derive(Deserialize)]
        struct Row {
            time_bucket: String,
            event_type: String,
            value: f64,
        }
        let rows: Vec<Row> = parse_jsonl(&result.body);
        if matches!(range, TimeRange::Quarter) {
            let daily = rows
                .into_iter()
                .map(|r| GroupedTimeSeriesPoint {
                    bucket: r.time_bucket,
                    group: r.event_type,
                    value: r.value,
                })
                .collect();
            rollup_grouped_to_weekly(daily).map_err(async_graphql::Error::new)
        } else {
            Ok(rows
                .into_iter()
                .map(|r| GroupedTimeSeriesPoint {
                    bucket: format_time_bucket(&r.time_bucket, granularity),
                    group: r.event_type,
                    value: r.value,
                })
                .collect())
        }
    }

    async fn users_over_time(
        &self,
        ctx: &Context<'_>,
        range: TimeRange,
    ) -> async_graphql::Result<Vec<TimeSeriesPoint>> {
        let querier = ctx.data::<Arc<dyn FlareDBQuerier>>()?;
        let filter = range.events_filter();
        let granularity = range.bucket_granularity();
        let time_col = range.events_time_column();

        let limit = range.query_limit();
        let sql = format!(
            "SELECT {time_col} AS time_bucket, \
             DISTINCTCOUNTHLL(canonical_id) AS value \
             FROM events \
             WHERE {filter} \
             GROUP BY time_bucket \
             ORDER BY time_bucket ASC \
             LIMIT {limit}"
        );

        let result = querier.query_with_stats(&sql).await.map_err(async_graphql::Error::new)?;
        if let Ok(collector) = ctx.data::<Arc<QueryStatsCollector>>() {
            collector.push(&result);
        }

        #[derive(Deserialize)]
        struct Row {
            time_bucket: String,
            value: f64,
        }
        let rows: Vec<Row> = parse_jsonl(&result.body);
        if matches!(range, TimeRange::Quarter) {
            let daily = rows
                .into_iter()
                .map(|r| TimeSeriesPoint { bucket: r.time_bucket, value: r.value })
                .collect();
            rollup_to_weekly(daily).map_err(async_graphql::Error::new)
        } else {
            Ok(rows
                .into_iter()
                .map(|r| TimeSeriesPoint {
                    bucket: format_time_bucket(&r.time_bucket, granularity),
                    value: r.value,
                })
                .collect())
        }
    }

    async fn sessions_over_time(
        &self,
        ctx: &Context<'_>,
        range: TimeRange,
    ) -> async_graphql::Result<Vec<TimeSeriesPoint>> {
        let querier = ctx.data::<Arc<dyn FlareDBQuerier>>()?;
        let filter = range.sessions_filter();
        let granularity = range.bucket_granularity();
        let time_col = range.sessions_time_column();

        let limit = range.query_limit();
        let sql = format!(
            "SELECT {time_col} AS time_bucket, \
             COUNT(*) AS value \
             FROM sessions \
             WHERE {filter} \
             GROUP BY time_bucket \
             ORDER BY time_bucket ASC \
             LIMIT {limit}"
        );

        let result = querier.query_with_stats(&sql).await.map_err(async_graphql::Error::new)?;
        if let Ok(collector) = ctx.data::<Arc<QueryStatsCollector>>() {
            collector.push(&result);
        }

        #[derive(Deserialize)]
        struct Row {
            time_bucket: String,
            value: f64,
        }
        let rows: Vec<Row> = parse_jsonl(&result.body);
        if matches!(range, TimeRange::Quarter) {
            let daily = rows
                .into_iter()
                .map(|r| TimeSeriesPoint { bucket: r.time_bucket, value: r.value })
                .collect();
            rollup_to_weekly(daily).map_err(async_graphql::Error::new)
        } else {
            Ok(rows
                .into_iter()
                .map(|r| TimeSeriesPoint {
                    bucket: format_time_bucket(&r.time_bucket, granularity),
                    value: r.value,
                })
                .collect())
        }
    }

    async fn avg_session_duration(
        &self,
        ctx: &Context<'_>,
        range: TimeRange,
    ) -> async_graphql::Result<Vec<TimeSeriesPoint>> {
        let querier = ctx.data::<Arc<dyn FlareDBQuerier>>()?;
        let filter = range.sessions_filter();
        let granularity = range.bucket_granularity();
        let time_col = range.sessions_time_column();

        let limit = range.query_limit();
        let sql = format!(
            "SELECT {time_col} AS time_bucket, \
             AVG(duration_sec) AS value \
             FROM sessions \
             WHERE {filter} AND duration_sec > 0 \
             GROUP BY time_bucket \
             ORDER BY time_bucket ASC \
             LIMIT {limit}"
        );

        let result = querier.query_with_stats(&sql).await.map_err(async_graphql::Error::new)?;
        if let Ok(collector) = ctx.data::<Arc<QueryStatsCollector>>() {
            collector.push(&result);
        }

        #[derive(Deserialize)]
        struct Row {
            time_bucket: String,
            value: f64,
        }
        let rows: Vec<Row> = parse_jsonl(&result.body);
        if matches!(range, TimeRange::Quarter) {
            let daily = rows
                .into_iter()
                .map(|r| TimeSeriesPoint {
                    bucket: r.time_bucket,
                    value: (r.value * 10.0).round() / 10.0,
                })
                .collect();
            rollup_avg_to_weekly(daily).map_err(async_graphql::Error::new)
        } else {
            Ok(rows
                .into_iter()
                .map(|r| TimeSeriesPoint {
                    bucket: format_time_bucket(&r.time_bucket, granularity),
                    value: (r.value * 10.0).round() / 10.0,
                })
                .collect())
        }
    }

    async fn top_pages(
        &self,
        ctx: &Context<'_>,
        range: TimeRange,
    ) -> async_graphql::Result<Vec<BreakdownRow>> {
        let querier = ctx.data::<Arc<dyn FlareDBQuerier>>()?;
        let filter = range.events_filter();

        let sql = format!(
            "SELECT page_url AS label, COUNT(*) AS value \
             FROM events \
             WHERE {filter} AND page_url != '' \
             GROUP BY label \
             ORDER BY value DESC \
             LIMIT 10"
        );

        let result = querier.query_with_stats(&sql).await.map_err(async_graphql::Error::new)?;
        if let Ok(collector) = ctx.data::<Arc<QueryStatsCollector>>() {
            collector.push(&result);
        }
        Ok(parse_jsonl(&result.body))
    }

    async fn device_breakdown(
        &self,
        ctx: &Context<'_>,
        range: TimeRange,
    ) -> async_graphql::Result<Vec<BreakdownRow>> {
        let querier = ctx.data::<Arc<dyn FlareDBQuerier>>()?;
        let filter = range.events_filter();

        let sql = format!(
            "SELECT device_type AS label, COUNT(*) AS value \
             FROM events \
             WHERE {filter} AND device_type != '' \
             GROUP BY label \
             ORDER BY value DESC"
        );

        let result = querier.query_with_stats(&sql).await.map_err(async_graphql::Error::new)?;
        if let Ok(collector) = ctx.data::<Arc<QueryStatsCollector>>() {
            collector.push(&result);
        }
        Ok(parse_jsonl(&result.body))
    }

    async fn browser_breakdown(
        &self,
        ctx: &Context<'_>,
        range: TimeRange,
    ) -> async_graphql::Result<Vec<BreakdownRow>> {
        let querier = ctx.data::<Arc<dyn FlareDBQuerier>>()?;
        let filter = range.events_filter();

        let sql = format!(
            "SELECT browser AS label, COUNT(*) AS value \
             FROM events \
             WHERE {filter} AND browser != '' \
             GROUP BY label \
             ORDER BY value DESC \
             LIMIT 10"
        );

        let result = querier.query_with_stats(&sql).await.map_err(async_graphql::Error::new)?;
        if let Ok(collector) = ctx.data::<Arc<QueryStatsCollector>>() {
            collector.push(&result);
        }
        Ok(parse_jsonl(&result.body))
    }

    async fn country_breakdown(
        &self,
        ctx: &Context<'_>,
        range: TimeRange,
    ) -> async_graphql::Result<Vec<BreakdownRow>> {
        let querier = ctx.data::<Arc<dyn FlareDBQuerier>>()?;
        let filter = range.events_filter();

        let sql = format!(
            "SELECT country AS label, COUNT(*) AS value \
             FROM events \
             WHERE {filter} AND country != '' \
             GROUP BY label \
             ORDER BY value DESC \
             LIMIT 10"
        );

        let result = querier.query_with_stats(&sql).await.map_err(async_graphql::Error::new)?;
        if let Ok(collector) = ctx.data::<Arc<QueryStatsCollector>>() {
            collector.push(&result);
        }
        Ok(parse_jsonl(&result.body))
    }
}

fn format_time_bucket(bucket: &str, granularity: &str) -> String {
    use chrono::{DateTime, Utc};

    if bucket.len() >= 13 && bucket.bytes().all(|b| b.is_ascii_digit()) {
        if let Ok(millis) = bucket.parse::<i64>() {
            if let Some(dt) = DateTime::<Utc>::from_timestamp_millis(millis) {
                return match granularity {
                    "hour" => dt.format("%H:00").to_string(),
                    _ => dt.format("%b %d").to_string(),
                };
            }
        }
    }

    match granularity {
        "hour" => {
            if bucket.len() >= 13 {
                format!("{}:00", &bucket[11..13])
            } else {
                bucket.to_string()
            }
        }
        _ => {
            use chrono::NaiveDate;
            NaiveDate::parse_from_str(&bucket[..10.min(bucket.len())], "%Y-%m-%d")
                .map(|d| d.format("%b %d").to_string())
                .unwrap_or_else(|_| bucket.to_string())
        }
    }
}

fn parse_date_bucket(bucket: &str) -> Result<NaiveDate, String> {
    let date = bucket.get(..10).unwrap_or(bucket);
    NaiveDate::parse_from_str(date, "%Y-%m-%d")
        .map_err(|_| format!("unreadable date bucket {bucket:?}"))
}

fn week_start(date: NaiveDate) -> Result<NaiveDate, String> {
    use chrono::Datelike;
    let iso = date.iso_week();
    NaiveDate::from_isoywd_opt(iso.year(), iso.week(), chrono::Weekday::Mon)
        .ok_or_else(|| format!("invalid ISO week for date {date}"))
}

fn rollup_to_weekly(daily_points: Vec<TimeSeriesPoint>) -> Result<Vec<TimeSeriesPoint>, String> {
    use std::collections::BTreeMap;

    let mut weeks: BTreeMap<NaiveDate, f64> = BTreeMap::new();
    for p in daily_points {
        let date = parse_date_bucket(&p.bucket)?;
        let start = week_start(date)?;
        *weeks.entry(start).or_default() += p.value;
    }
    Ok(weeks
        .into_iter()
        .map(|(date, value)| TimeSeriesPoint {
            bucket: date.format("%b %d").to_string(),
            value,
        })
        .collect())
}

fn rollup_grouped_to_weekly(
    daily_points: Vec<GroupedTimeSeriesPoint>,
) -> Result<Vec<GroupedTimeSeriesPoint>, String> {
    use std::collections::BTreeMap;

    let mut weeks: BTreeMap<(NaiveDate, String), f64> = BTreeMap::new();
    for p in daily_points {
        let date = parse_date_bucket(&p.bucket)?;
        let start = week_start(date)?;
        *weeks.entry((start, p.group)).or_default() += p.value;
    }
    Ok(weeks
        .into_iter()
        .map(|((date, group), value)| GroupedTimeSeriesPoint {
            bucket: date.format("%b %d").to_string(),
            group,
            value,
        })
        .collect())
}

fn rollup_avg_to_weekly(daily_points: Vec<TimeSeriesPoint>) -> Result<Vec<TimeSeriesPoint>, String> {
    use std::collections::BTreeMap;

    let mut weeks: BTreeMap<NaiveDate, (f64, usize)> = BTreeMap::new();
    for p in daily_points {
        let date = parse_date_bucket(&p.bucket)?;
        let start = week_start(date)?;
        let entry = weeks.entry(start).or_default();
        entry.0 += p.value;
        entry.1 += 1;
    }
    Ok(weeks
        .into_iter()
        .map(|(date, (sum, count))| TimeSeriesPoint {
            bucket: date.format("%b %d").to_string(),
            value: ((sum / count as f64) * 10.0).round() / 10.0,
        })
        .collect())
}
