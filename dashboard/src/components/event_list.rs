use leptos::prelude::*;
use leptos_meta::Title;
use crate::app::DevMode;
use crate::components::avatar::marble_avatar_svg;
use crate::components::petname::petname;
use crate::components::relative_time::RelativeTime;
use crate::components::live_toggle::LiveToggle;
use crate::server::api::{get_all_events, EventRow};
use crate::util::*;

const MAX_EVENTS: usize = 200;

/// `events` without repeats. The store can hold an event twice (after a crash), and the
/// event tables are keyed by event id.
pub(crate) fn unique_events(events: Vec<EventRow>) -> Vec<EventRow> {
    let mut seen = std::collections::HashSet::new();
    events
        .into_iter()
        .filter(|event| seen.insert(event.event_id.clone()))
        .collect()
}

/// A row of the table: its event id, the event, and whether it is still sliding in.
///
/// The flag is reference counted, so a row that leaves the table takes its state with
/// it. The page runs for as long as it is open, so nothing may be kept per past event.
pub(crate) type EventEntry = (String, EventRow, ArcRwSignal<bool>);

/// Adds the stored events the page asked for to the table, newest first. Events that
/// arrived live while they were on their way keep their rows.
pub(crate) fn merge_history(rows: &mut Vec<EventEntry>, history: Vec<EventRow>) {
    let shown: std::collections::HashSet<String> = rows.iter().map(|(id, _, _)| id.clone()).collect();
    rows.extend(
        unique_events(history)
            .into_iter()
            .filter(|e| !shown.contains(&e.event_id))
            .map(|e| (e.event_id.clone(), e, ArcRwSignal::new(false))),
    );
    rows.sort_by_cached_key(|(_, e, _)| std::cmp::Reverse(parse_timestamp(&e.event_time)));
    rows.truncate(MAX_EVENTS);
}

pub fn event_type_label(et: &str) -> &'static str {
    match et {
        "page_view" => "Page View",
        "click" => "Click",
        "signup" => "Signup",
        "login" => "Login",
        "feature_used" => "Feature",
        _ => "Event",
    }
}

pub fn event_type_class(et: &str) -> &'static str {
    match et {
        "page_view" => "badge-page-view",
        "click" => "badge-click",
        "signup" => "badge-signup",
        "login" => "badge-login",
        "feature_used" => "badge-feature",
        _ => "badge-default",
    }
}

#[component]
pub fn EventListPage() -> impl IntoView {
    let dev = expect_context::<DevMode>();
    Effect::new(move || {
        dev.query_stats.set(Vec::new());
    });
    let events = Resource::new(
        || (),
        |_| get_all_events(None, None),
    );

    let paused = RwSignal::new(false);
    let rows: RwSignal<Vec<EventEntry>> = RwSignal::new(Vec::new());
    // Route-owned "initial fetch resolved" flag. Drives the skeleton/empty/table
    // switch from a signal instead of reading the `events` resource inside the view,
    // which would leave orphaned DOM on navigation (see user_detail.rs for the full
    // explanation of the late-resolving-Suspense leak).
    let loaded = RwSignal::new(false);
    let error: RwSignal<Option<String>> = RwSignal::new(None);
    Effect::new(move || {
        match events.get() {
            Some(Ok(result)) => {
                dev.query_stats.update(|s| s.extend(result.stats));
                rows.update(|rows| merge_history(rows, result.data));
                error.set(None);
                loaded.set(true);
            }
            Some(Err(e)) => {
                error.set(Some(e.to_string()));
                loaded.set(true);
            }
            None => {}
        }
    });

    #[cfg(feature = "hydrate")]
    {
        use crate::websocket::EventStream;

        let EventStream(event_signal) = expect_context::<EventStream>();

        // The stream outlives the page, so it still holds the last visit's final event.
        event_signal.set(None);

        let ws_handle = send_wrapper::SendWrapper::new(
            crate::websocket::subscribe_live_events(event_signal),
        );
        on_cleanup(move || ws_handle.disconnect());

        Effect::new(move || {
            let Some(event) = event_signal.get() else { return };
            if paused.get_untracked() { return; }

            let eid = event.event_id.clone();
            let row = EventRow {
                event_id: event.event_id,
                event_type: event.event_type,
                tenant_id: event.tenant_id,
                event_time: event.event_time,
                canonical_id: event.canonical_id,
                anonymous_id: event.anonymous_id,
                user_id: event.user_id,
                page_url: event.page_url,
                device_type: event.device_type,
                browser: event.browser,
                country: event.country,
            };

            rows.update(|r| {
                // The stored events the page opened with may arrive live as well.
                if r.iter().any(|(id, _, _)| *id == eid) {
                    return;
                }
                r.insert(0, (eid, row, ArcRwSignal::new(true)));
                if r.len() > MAX_EVENTS {
                    r.truncate(MAX_EVENTS);
                }
            });
        });
    }

    // Its own memo, so that the table is not rebuilt for every event that arrives.
    let empty = Memo::new(move |_| rows.with(Vec::is_empty));

    view! {
        <Title text="Events — Arcstream"/>
        <div class="page-header-row">
            <div class="page-title-group">
                <h2>"Events"</h2>
                <LiveToggle paused />
            </div>
        </div>
        // Render from the route-owned `rows`/`loaded`/`error` signals, never from a
        // resource read inside the view. Reading the resource inside <Suspense> left
        // orphaned table DOM on navigation (the late-resolved fragment mounted into
        // <main> after the route owner was disposed). Signals are torn down
        // synchronously on navigation, so nothing can leak. The skeleton is shown
        // until the initial fetch resolves; on the server `loaded` is false, and the
        // client hydrates the same skeleton before the seeding effect runs, so there
        // is no hydration mismatch.
        {move || {
            if let Some(e) = error.get() {
                return view! { <div class="loading">{format!("Error: {e}")}</div> }.into_any();
            }
            if !loaded.get() {
                return view! {
                    <table class="event-table skeleton-table" aria-label="Live events">
                        <thead>
                            <tr>
                                <th>{"\u{00a0}"}</th>
                                <th>{"\u{00a0}"}</th>
                                <th>{"\u{00a0}"}</th>
                                <th>{"\u{00a0}"}</th>
                                <th class="hide-mobile">{"\u{00a0}"}</th>
                                <th class="hide-mobile">{"\u{00a0}"}</th>
                            </tr>
                        </thead>
                        <tbody>
                            {(0..100).map(|_| view! {
                                <tr class="skeleton-row">
                                    <td>{"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}</td>
                                    <td><span class="badge-event badge-default">{"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}</span></td>
                                    <td>
                                        <div class="user-identity compact">
                                            <span class="user-avatar"><div class="skel-circle" style="width:22px;height:22px"></div></span>
                                            <span class="user-petname">{"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}</span>
                                        </div>
                                    </td>
                                    <td class="page-url">{"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}</td>
                                    <td class="hide-mobile">
                                        <span class="device-inline">{"\u{00a0}\u{00a0}"}</span>
                                        {"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}
                                    </td>
                                    <td class="hide-mobile">
                                        <span class="flag">{"\u{00a0}"}</span>
                                        {" \u{00a0}\u{00a0}\u{00a0}\u{00a0}"}
                                    </td>
                                </tr>
                            }).collect::<Vec<_>>()}
                        </tbody>
                    </table>
                }.into_any();
            }
            if empty.get() {
                return view! {
                    <div class="empty-state">
                        <svg class="empty-icon" viewBox="0 0 48 48" fill="none" xmlns="http://www.w3.org/2000/svg">
                            <circle cx="24" cy="24" r="20" stroke="currentColor" stroke-width="1.5" opacity="0.3"/>
                            <circle cx="24" cy="24" r="12" stroke="currentColor" stroke-width="1.5" opacity="0.5"/>
                            <circle cx="24" cy="24" r="4" fill="currentColor" opacity="0.6"/>
                        </svg>
                        <p>"Waiting for events"</p>
                        <span class="empty-sub">"Events appear here as the demo's simulated visitors browse."</span>
                    </div>
                }.into_any();
            }
            view! {
                <table class="event-table" aria-label="Live events">
                    <thead>
                        <tr>
                            <th>"Time"</th>
                            <th>"Type"</th>
                            <th>"User"</th>
                            <th>"Page"</th>
                            <th class="hide-mobile">"Device"</th>
                            <th class="hide-mobile">"Country"</th>
                        </tr>
                    </thead>
                    <tbody aria-live="polite">
                        <For
                            each=move || rows.get()
                            key=|(eid, _, _)| eid.clone()
                            let:entry
                        >
                            <EventRowView event=entry.1 is_new=entry.2 />
                        </For>
                    </tbody>
                </table>
            }.into_any()
        }}
    }
}

#[component]
fn EventRowView(
    event: EventRow,
    is_new: ArcRwSignal<bool>,
) -> impl IntoView {
    let e = event;
    let avatar_svg = marble_avatar_svg(&e.canonical_id, 22);
    let display_name = petname(&e.canonical_id);
    let nav_path = format!("/events/{}/{}/{}?t={}", e.tenant_id, e.canonical_id, e.event_id, &e.event_time[..10.min(e.event_time.len())]);
    let event_time = e.event_time.clone();
    let badge_class = format!("badge-event {}", event_type_class(&e.event_type));
    let label = event_type_label(&e.event_type);
    let flag = country_flag(&e.country);
    let cname = country_name(&e.country);
    let device_icon = device_svg(&e.device_type);

    view! {
        <tr
            class={
                let is_new = is_new.clone();
                move || if is_new.get() { "row-new" } else { "" }
            }
            on:animationend=move |_| { is_new.set(false); }
            on:click=move |_| {
                let nav = leptos_router::hooks::use_navigate();
                nav(&nav_path, Default::default());
            }
        >
            <td><RelativeTime timestamp=event_time /></td>
            <td><span class=badge_class>{label}</span></td>
            <td>
                <span class="user-identity compact">
                    <span class="user-avatar" inner_html=avatar_svg></span>
                    <span class="user-petname">{display_name}</span>
                </span>
            </td>
            <td class="page-url">{e.page_url}</td>
            <td class="hide-mobile">
                <span class="device-inline" inner_html=device_icon></span>
                {format!(" {}", e.browser)}
            </td>
            <td class="hide-mobile">
                <span class="flag">{flag}</span>
                " "
                {cname}
            </td>
        </tr>
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_arriving_after_live_rows_goes_beneath_them() {
        let event = |id: &str, second: u32| -> EventRow {
            serde_json::from_value(serde_json::json!({
                "eventId": id, "eventType": "click", "tenantId": "t",
                "eventTime": format!("2026-01-01 00:00:{second:02}.000"),
                "canonicalId": "c", "anonymousId": "a", "userId": "", "pageUrl": "/",
                "deviceType": "mobile", "browser": "Safari", "country": "AU"
            }))
            .expect("event")
        };
        let live = |e: EventRow| (e.event_id.clone(), e, ArcRwSignal::new(true));
        let mut rows = vec![live(event("newest", 30)), live(event("both", 20))];
        merge_history(&mut rows, vec![event("both", 20), event("older", 10), event("older", 10)]);
        let ids: Vec<&str> = rows.iter().map(|(id, _, _)| id.as_str()).collect();
        assert_eq!(ids, ["newest", "both", "older"]);

        let mut rows = vec![live(event("kept", 59))];
        let history = (0..MAX_EVENTS).map(|n| event(&n.to_string(), 1)).collect();
        merge_history(&mut rows, history);
        assert_eq!(rows.len(), MAX_EVENTS);
        assert_eq!(rows[0].0, "kept");
    }

    #[test]
    fn a_stored_event_held_twice_is_listed_once() {
        let event = |id: &str| -> EventRow {
            serde_json::from_value(serde_json::json!({
                "eventId": id, "eventType": "click", "tenantId": "t", "eventTime": "2026-01-01 00:00:00.000",
                "canonicalId": "c", "anonymousId": "a", "userId": "", "pageUrl": "/",
                "deviceType": "mobile", "browser": "Safari", "country": "AU"
            }))
            .expect("event")
        };
        let unique = unique_events(vec![event("one"), event("one"), event("two")]);
        let ids: Vec<&str> = unique.iter().map(|event| event.event_id.as_str()).collect();
        assert_eq!(ids, ["one", "two"]);
    }
}
