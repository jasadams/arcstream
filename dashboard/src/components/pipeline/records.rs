//! A live sample of a topic's records, as a short table with the newest on top.

// Records only arrive in the browser.
#![cfg_attr(not(any(feature = "hydrate", test)), allow(dead_code))]

use std::collections::VecDeque;

use leptos::prelude::*;
use serde_json::Value;

use crate::components::live_toggle::LiveToggle;

/// The rows the table shows.
const ROWS: usize = 6;

#[derive(Clone, Debug, serde::Deserialize)]
pub struct TopicRecord {
    pub json: String,
    pub time: String,
    /// Already on the topic when we started watching, so shown without movement.
    pub backlog: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Text,
    /// Shown as `HH:MM:SS`, from a timestamp or epoch milliseconds.
    Time,
    /// A UUID is cut to its first eight characters.
    Id,
    Duration,
}

struct Column {
    heading: &'static str,
    field: &'static str,
    kind: Kind,
    /// Also shown on a narrow screen.
    narrow: bool,
}

const fn column(heading: &'static str, field: &'static str, kind: Kind, narrow: bool) -> Column {
    Column { heading, field, kind, narrow }
}

use Kind::{Duration, Id, Text, Time};

fn columns(topic: &str) -> &'static [Column] {
    match topic {
        "raw-events" => const { &[
            column("Time UTC", "event_time", Time, true),
            column("Event", "event_type", Text, true),
            column("Tenant", "tenant_id", Text, false),
            column("Page", "page_url", Text, true),
            column("Anonymous ID", "anonymous_id", Id, false),
            column("User ID", "user_id", Id, false),
        ] },
        "identity-capture" => const { &[
            column("Time UTC", "event_time", Time, true),
            column("Event", "event_type", Text, false),
            column("Tenant", "tenant_id", Text, false),
            column("Anon ID", "anonymous_id", Id, true),
            column("User ID", "user_id", Id, true),
            column("Canonical ID", "canonical_id", Id, true),
        ] },
        "unified-events" => const { &[
            column("Time UTC", "event_time", Time, true),
            column("Event", "event_type", Text, true),
            column("Tenant", "tenant_id", Text, false),
            column("Page", "page_url", Text, true),
            column("Canonical ID", "canonical_id", Id, true),
            column("Country", "country", Text, false),
        ] },
        "identity-merges" => const { &[
            column("Time UTC", "merged_at", Time, true),
            column("Tenant", "tenant_id", Text, false),
            column("Old ID", "old_canonical_id", Id, true),
            column("Canonical ID", "canonical_id", Id, true),
        ] },
        "session-events" => const { &[
            column("Ended UTC", "end_time", Time, true),
            column("Tenant", "tenant_id", Text, false),
            column("Canonical ID", "canonical_id", Id, true),
            column("Duration", "duration_sec", Duration, true),
            column("Events", "event_count", Text, true),
            column("Device", "device_type", Text, false),
        ] },
        "profile-updates" => const { &[
            column("Seen UTC", "last_seen", Time, true),
            column("Tenant", "tenant_id", Text, false),
            column("Canonical ID", "canonical_id", Id, true),
            column("Total events", "total_events", Text, true),
            column("Last page", "last_page", Text, false),
            column("Action", "action", Text, true),
        ] },
        _ => unreachable!("not a pipeline topic: {topic}"),
    }
}

fn short_id(id: &str) -> &str {
    let uuid = id.len() == 36
        && id.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        });
    if uuid { &id[..8] } else { id }
}

fn duration(seconds: u64) -> String {
    match (seconds / 3600, seconds % 3600 / 60, seconds % 60) {
        (0, 0, s) => format!("{s}s"),
        (0, m, s) => format!("{m}m {s}s"),
        (h, m, _) => format!("{h}h {m}m"),
    }
}

/// What a column shows of `record`; `None` when the value is missing or empty.
fn cell(record: &Value, column: &Column) -> Option<String> {
    let value = record.get(column.field)?;
    let text = match value {
        Value::String(text) if !text.is_empty() => text.clone(),
        Value::Number(number) => number.to_string(),
        _ => return None,
    };
    match column.kind {
        Text => Some(text),
        Id => Some(short_id(&text).to_owned()),
        Time => match value.as_i64() {
            Some(millis) => chrono::DateTime::from_timestamp_millis(millis)
                .map(|at| at.format("%H:%M:%S").to_string()),
            None => crate::util::parse_timestamp(&text).map(|at| at.format("%H:%M:%S").to_string()),
        },
        Duration => value.as_u64().map(duration),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Row {
    /// Keeps a row's element while it moves down the table.
    number: u64,
    /// The record and when it was written: the query API sends its recent records again
    /// after a reconnect.
    source: (String, String),
    cells: Vec<Option<String>>,
}

#[derive(Default)]
struct Feed {
    /// The newest records, kept up to date while paused.
    latest: VecDeque<Row>,
    /// What the table holds: one more than [`ROWS`] while the oldest slides out of sight.
    shown: VecDeque<Row>,
    paused: bool,
    /// Counts the arrivals to animate, so each restarts the movement; 0 when at rest.
    moves: u64,
    received: u64,
}

impl Feed {
    fn add(&mut self, columns: &[Column], record: TopicRecord) {
        let source = (record.json, record.time);
        if self.latest.iter().any(|row| row.source == source) {
            return;
        }
        let Ok(value) = serde_json::from_str::<Value>(&source.0) else {
            return;
        };
        self.received += 1;
        let row = Row {
            number: self.received,
            source,
            cells: columns.iter().map(|column| cell(&value, column)).collect(),
        };
        // Newest on top. A new connection sends the topic's last records, which can include
        // ones the sample skipped, older than some already held.
        let place = |rows: &VecDeque<Row>| {
            rows.iter().position(|held| held.source.1 <= row.source.1).unwrap_or(rows.len())
        };
        self.latest.insert(place(&self.latest), row.clone());
        self.latest.truncate(ROWS);
        if !self.paused {
            self.shown.insert(place(&self.shown), row);
            self.shown.truncate(ROWS + 1);
            self.moves = if record.backlog { 0 } else { self.moves + 1 };
        }
    }

    fn set_paused(&mut self, paused: bool) {
        if paused == self.paused {
            return;
        }
        self.paused = paused;
        self.moves = 0;
        if paused {
            self.shown.truncate(ROWS);
        } else {
            // What arrived meanwhile is not replayed.
            self.shown = self.latest.clone();
        }
    }
}

#[component]
pub fn Records(topic: &'static str) -> impl IntoView {
    let columns = columns(topic);
    let feed = RwSignal::new(Feed::default());
    let paused = RwSignal::new(false);
    Effect::new(move || {
        let paused = paused.get();
        feed.update(|feed| feed.set_paused(paused));
    });

    #[cfg(feature = "hydrate")]
    {
        let ws = send_wrapper::SendWrapper::new(crate::websocket::subscribe_topic_records(
            &super::model::topic_name(topic),
            move |record| {
                feed.try_update(|feed| feed.add(columns, record));
            },
        ));
        on_cleanup(move || ws.disconnect());
    }

    let narrow = |column: &Column| (!column.narrow).then_some("pl-wide-only");
    let headings = columns
        .iter()
        .map(|column| view! { <th scope="col" class=narrow(column) class:pl-time=column.kind == Time>{column.heading}</th> })
        .collect_view();
    let cells = move |row: &Row| {
        columns
            .iter()
            .zip(&row.cells)
            .map(|(column, cell)| match cell {
                Some(text) => view! { <td class=narrow(column)>{text.clone()}</td> }.into_any(),
                None => view! { <td class=narrow(column)><span class="pl-empty">"\u{2014}"</span></td> }.into_any(),
            })
            .collect_view()
    };

    view! {
        <div class="pl-records-head">
            <h4>"Live sample, up to 1 record a second"</h4>
            <LiveToggle paused />
        </div>
        <div class="pl-records">
            <table>
                <thead><tr>{headings}</tr></thead>
                // Two names for one movement: switching between them starts it again.
                <tbody
                    class:pl-roll-a=move || feed.with(|f| f.moves % 2 == 1)
                    class:pl-roll-b=move || feed.with(|f| f.moves > 0 && f.moves % 2 == 0)
                >
                    <Show when=move || feed.with(|f| f.shown.is_empty())>
                        <tr><td class="pl-waiting" colspan=columns.len()>"Waiting for a record\u{2026}"</td></tr>
                    </Show>
                    <For
                        each=move || feed.with(|f| f.shown.iter().cloned().collect::<Vec<_>>())
                        key=|row| row.number
                        children=move |row| {
                            let number = row.number;
                            let leaving = move || {
                                feed.with(|f| f.shown.iter().position(|r| r.number == number).is_some_and(|i| i >= ROWS))
                            };
                            view! { <tr aria-hidden=move || leaving().then_some("true")>{cells(&row)}</tr> }
                        }
                    />
                </tbody>
            </table>
        </div>
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn record(value: Value, backlog: bool) -> TopicRecord {
        TopicRecord { json: value.to_string(), time: "t".into(), backlog }
    }

    fn event(n: usize) -> TopicRecord {
        record(json!({ "event_type": n.to_string() }), false)
    }

    fn events(rows: &VecDeque<Row>) -> Vec<String> {
        rows.iter().map(|row| row.cells[1].clone().unwrap()).collect()
    }

    fn numbers(range: std::ops::Range<usize>) -> Vec<String> {
        range.rev().map(|n| n.to_string()).collect()
    }

    fn cells(topic: &str, value: Value) -> Vec<String> {
        let mut feed = Feed::default();
        feed.add(columns(topic), record(value, false));
        feed.shown[0].cells.iter().map(|c| c.clone().unwrap_or("-".into())).collect()
    }

    #[test]
    fn six_newest_rows_one_more_leaving_and_repeats_ignored() {
        let mut feed = Feed::default();
        let columns = columns("raw-events");
        for n in 0..ROWS + 5 {
            feed.add(columns, event(n));
        }
        feed.add(columns, event(ROWS + 4));
        feed.add(columns, event(6));
        assert_eq!(events(&feed.shown), numbers(4..11));
        assert_eq!(events(&feed.latest), numbers(5..11));
        assert_eq!(feed.moves, 11);
    }

    #[test]
    fn the_opening_records_do_not_move_and_later_ones_do() {
        let mut feed = Feed::default();
        for n in 0..3 {
            feed.add(columns("raw-events"), record(json!({ "event_type": n }), true));
            assert_eq!(feed.moves, 0);
        }
        feed.add(columns("raw-events"), event(3));
        assert_eq!(feed.moves, 1);
    }

    #[test]
    fn pause_holds_the_table_and_resume_shows_the_newest_without_movement() {
        let mut feed = Feed::default();
        let columns = columns("raw-events");
        for n in 0..8 {
            feed.add(columns, event(n));
        }
        feed.set_paused(true);
        for n in 8..20 {
            feed.add(columns, event(n));
        }
        assert_eq!(events(&feed.shown), numbers(2..8));
        feed.set_paused(false);
        assert_eq!(events(&feed.shown), numbers(14..20));
        assert_eq!(feed.moves, 0);
    }

    const ID: &str = "5ade2ec7-23aa-47e6-742f-c9d9798e50cf";

    #[test]
    fn each_topic_shows_its_columns() {
        let event = json!({
            "event_time": "2026-12-29 02:25:22.088", "event_type": "click", "tenant_id": "initech",
            "page_url": "/billing", "anonymous_id": ID, "user_id": "user-initech-030",
            "canonical_id": ID, "country": "BR"
        });
        assert_eq!(cells("raw-events", event.clone()),
            ["02:25:22", "click", "initech", "/billing", "5ade2ec7", "user-initech-030"]);
        assert_eq!(cells("identity-capture", event.clone()),
            ["02:25:22", "click", "initech", "5ade2ec7", "user-initech-030", "5ade2ec7"]);
        assert_eq!(cells("unified-events", event),
            ["02:25:22", "click", "initech", "/billing", "5ade2ec7", "BR"]);
        assert_eq!(
            cells("identity-merges", json!({
                "merged_at": "2026-12-29 02:20:05.539", "tenant_id": "initech",
                "old_canonical_id": ID, "canonical_id": ID
            })),
            ["02:20:05", "initech", "5ade2ec7", "5ade2ec7"]);
        assert_eq!(
            cells("session-events", json!({
                "end_time": "2026-12-29 01:55:05.610", "tenant_id": "initech", "canonical_id": ID,
                "duration_sec": 877, "event_count": 29, "device_type": "tablet"
            })),
            ["01:55:05", "initech", "5ade2ec7", "14m 37s", "29", "tablet"]);
        assert_eq!(
            cells("profile-updates", json!({
                "last_seen": 1798511124281_i64, "tenant_id": "initech", "canonical_id": ID,
                "total_events": 0, "last_page": "/settings", "action": "update"
            })),
            ["02:25:24", "initech", "5ade2ec7", "0", "/settings", "update"]);
    }

    #[test]
    fn empty_null_and_missing_values_are_empty_cells() {
        assert_eq!(
            cells("raw-events", json!({ "event_type": "", "tenant_id": null, "user_id": "" })),
            ["-"; 6]);
    }

    #[test]
    fn records_sent_again_after_a_reconnect_stay_in_time_order() {
        let mut feed = Feed::default();
        let columns = columns("raw-events");
        let at = |n: usize, backlog| TopicRecord {
            time: format!("2026-01-01 00:00:{n:02}.000"),
            ..record(json!({ "event_type": n.to_string() }), backlog)
        };
        // The sample holds every other record; a new connection sends the last six of all.
        for n in [2, 4, 6, 8, 10, 12] {
            feed.add(columns, at(n, false));
        }
        for n in 7..=12 {
            feed.add(columns, at(n, true));
        }
        assert_eq!(events(&feed.latest), numbers(7..13));
        assert_eq!(events(&feed.shown)[..ROWS], numbers(7..13));
    }

    #[test]
    fn durations_read_naturally() {
        assert_eq!([0, 59, 60, 3661].map(duration), ["0s", "59s", "1m 0s", "1h 1m"]);
    }
}
