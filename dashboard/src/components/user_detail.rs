use leptos::prelude::*;
use leptos_meta::Title;
use leptos_router::components::A;
use leptos_router::hooks::use_params_map;
use crate::components::avatar::marble_avatar_svg;
use crate::components::petname::petname;
use crate::components::event_list::{event_type_class, event_type_label, merge_history, EventEntry};
use crate::components::relative_time::RelativeTime;
use crate::components::stats_bar::RollingCounter;
use crate::server::api::{get_live_profile, get_events, EventRow, LiveProfile};
use crate::util::*;

type TimelineEntry = EventEntry;

/// Adds stored history to the timeline without dropping live events that arrived
/// first, and drops rows belonging to a previously visited profile.
#[cfg_attr(not(feature = "hydrate"), allow(dead_code))]
fn merge_timeline(
    entries: &mut Vec<TimelineEntry>,
    tenant: &str,
    canonical: &str,
    fetched: Vec<EventRow>,
) {
    entries.retain(|(_, event, _)| {
        event.tenant_id == tenant && event.canonical_id == canonical
    });
    let fetched = fetched
        .into_iter()
        .filter(|event| event.tenant_id == tenant && event.canonical_id == canonical)
        .collect();
    merge_history(entries, fetched);
}

#[cfg_attr(not(feature = "hydrate"), allow(dead_code))]
fn same_profile(tenant: &str, canonical: &str, incoming_tenant: &str, incoming_canonical: &str) -> bool {
    tenant == incoming_tenant && canonical == incoming_canonical
}

/// The profile shown for the current route: latest live update if it belongs
/// here, otherwise the fetched profile only if it belongs here too.
fn profile_for_route(
    live: Option<LiveProfile>,
    fetched: Option<LiveProfile>,
    tenant: &str,
    canonical: &str,
) -> Option<LiveProfile> {
    live.filter(|p| same_profile(tenant, canonical, &p.tenant_id, &p.canonical_id))
        .or_else(|| {
            fetched.filter(|p| same_profile(tenant, canonical, &p.tenant_id, &p.canonical_id))
        })
}

fn format_completed_duration(value: Option<f64>) -> String {
    value
        .map(|seconds| {
            let total = seconds.round() as u64;
            format!("{}m {}s", total / 60, total % 60)
        })
        .unwrap_or_else(|| "—".into())
}

#[component]
pub fn UserDetailPage() -> impl IntoView {
    let params = use_params_map();
    let tenant_id = move || {
        params.read().get("tenant").unwrap_or_default()
    };
    let canonical_id = move || {
        params.read().get("id").unwrap_or_default()
    };

    let profile = Resource::new(
        move || (tenant_id(), canonical_id()),
        |(tenant, cid)| get_live_profile(tenant, cid),
    );

    // Seeds the route-owned `live_events` signal (read only by the client effect
    // below, never inside <Suspense> in the view). Rendering the timeline from the
    // signal instead of this resource is what stops late-resolving Suspense fragments
    // from orphaning DOM on navigation. The `#[allow]` covers SSR, where the seeding
    // effect doesn't run so the binding is unused.
    #[cfg_attr(feature = "ssr", allow(unused_variables))]
    let events = Resource::new(
        move || (tenant_id(), canonical_id()),
        |(tenant, cid)| get_events(tenant, cid),
    );

    #[cfg(feature = "hydrate")]
    let (live_profile, live_events) = {
        use std::rc::Rc;
        use std::cell::RefCell;
        use crate::websocket::{ProfileStream, EventStream, WsHandle};

        let (live_profile, set_live_profile) = signal(Option::<LiveProfile>::None);
        let (live_events, set_live_events) = signal(Vec::<TimelineEntry>::new());

        Effect::new(move || {
            let tenant = tenant_id();
            let canonical = canonical_id();
            set_live_profile.update(|current| {
                if current.as_ref().is_some_and(|p| {
                    !same_profile(&tenant, &canonical, &p.tenant_id, &p.canonical_id)
                }) {
                    *current = None;
                }
            });
            if let Some(Ok(Some(p))) = profile.get() {
                if same_profile(&tenant, &canonical, &p.tenant_id, &p.canonical_id) {
                    set_live_profile.set(Some(p));
                }
            }
        });

        Effect::new(move || {
            let tenant = tenant_id();
            let canonical = canonical_id();
            let fetched = events.get();
            set_live_events.update(|entries| match fetched {
                Some(Ok(fetched)) => merge_timeline(entries, &tenant, &canonical, fetched),
                _ => entries.retain(|(_, event, _)| {
                    event.tenant_id == tenant && event.canonical_id == canonical
                }),
            });
        });

        let profile_signal = expect_context::<ProfileStream>().0;
        let event_signal = expect_context::<EventStream>().0;

        Effect::new(move || {
            let Some(update) = profile_signal.get() else { return };
            let cid = canonical_id();
            if same_profile(&tenant_id(), &cid, &update.tenant_id, &update.canonical_id) {
                set_live_profile.set(Some(update.profile));
            }
        });

        Effect::new(move || {
            let Some(event) = event_signal.get() else { return };
            let cid = canonical_id();
            if same_profile(&tenant_id(), &cid, &event.tenant_id, &event.canonical_id) {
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
                set_live_events.update(|current| {
                    if !current.iter().any(|(id, _, _)| *id == eid) {
                        current.insert(0, (eid, row, ArcRwSignal::new(true)));
                    }
                });
            }
        });

        let handles: Rc<RefCell<Vec<WsHandle>>> = Rc::new(RefCell::new(Vec::new()));
        let handles_cleanup = send_wrapper::SendWrapper::new(handles.clone());

        Effect::new(move || {
            let tid = tenant_id();
            let cid = canonical_id();

            for h in handles.borrow_mut().drain(..) {
                h.disconnect();
            }

            let h1 = crate::websocket::subscribe_profile_update(&tid, &cid, profile_signal);
            let h2 = crate::websocket::subscribe_live_events_filtered(&tid, event_signal);
            handles.borrow_mut().extend([h1, h2]);
        });

        on_cleanup(move || {
            for h in handles_cleanup.borrow_mut().drain(..) {
                h.disconnect();
            }
        });

        (live_profile, live_events)
    };

    #[cfg(not(feature = "hydrate"))]
    let (live_profile, live_events) = {
        let (lp, _) = signal(Option::<LiveProfile>::None);
        let (le, _) = signal(Vec::<TimelineEntry>::new());
        (lp, le)
    };

    let total_events = RwSignal::new(0u64);
    let events_7d = RwSignal::new(0u64);
    let avg_session = RwSignal::new(None::<f64>);
    let page_views = RwSignal::new(0u64);
    let clicks = RwSignal::new(0u64);
    let logins = RwSignal::new(0u64);
    let feature_uses = RwSignal::new(0u64);

    let profile_data = Memo::new(move |_| {
        let tenant = tenant_id();
        let canonical = canonical_id();
        profile_for_route(
            live_profile.get(),
            profile.get().and_then(|r| r.ok()).flatten(),
            &tenant,
            &canonical,
        )
    });

    Effect::new(move || {
        if let Some(p) = profile_data.get() {
            total_events.set(p.total_events);
            events_7d.set(p.events_7d);
            avg_session.set(p.avg_session_duration_sec);
            page_views.set(p.page_views);
            clicks.set(p.clicks);
            logins.set(p.logins);
            feature_uses.set(p.feature_uses);
        } else {
            total_events.set(0);
            events_7d.set(0);
            avg_session.set(None);
            page_views.set(0);
            clicks.set(0);
            logins.set(0);
            feature_uses.set(0);
        }
    });

    let page_title = move || format!("{} — Arcstream", petname(&canonical_id()));

    view! {
        <Title text=page_title/>
        <A href="/profiles" attr:class="back-link">"\u{2190} Back to Profiles"</A>

        // Layout shift prevention: this skeleton uses the REAL CSS classes (stat-card,
        // label, value, subtitle, etc.) with &nbsp; content so heights are computed by
        // the same rules as real content. Do NOT replace with skel-bar elements or a
        // min-height — those drift when any font/padding/margin changes.
        <Suspense fallback=move || view! {
            <div class="profile-header profile-placeholder">
                <div class="profile-identity">
                    <span class="profile-avatar"><div class="skel-circle" style="width:48px;height:48px"></div></span>
                    <div>
                        <h2>{"\u{00a0}"}</h2>
                        <div class="subtitle">
                            // Real subtitle has two lines: canonical_id · User · tenant
                            // then subtitle-meta with First seen · Last seen · device · page
                            <span class="mono">{"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}</span>
                            " \u{00b7} "
                            {"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}
                            <div class="subtitle-meta">
                                {"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0} \u{00b7} \u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}
                            </div>
                        </div>
                    </div>
                </div>
                <div class="stats-row">
                    {(0..6).map(|_| view! {
                        <div class="stat-card"><div class="label">{"\u{00a0}"}</div><div class="value">{"\u{00a0}"}</div></div>
                    }).collect::<Vec<_>>()}
                </div>
                <div class="stats-row">
                    {(0..4).map(|_| view! {
                        <div class="stat-card"><div class="label">{"\u{00a0}"}</div><div class="value">{"\u{00a0}"}</div></div>
                    }).collect::<Vec<_>>()}
                </div>
                <div class="section-title">{"\u{00a0}"}</div>
                <div class="tag-list">
                    <span class="badge badge-event">{"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}</span>
                    <span class="badge badge-event">{"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}</span>
                    <span class="badge badge-event">{"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}</span>
                </div>
                <div class="section-title">{"\u{00a0}"}</div>
                <div class="tag-list">
                    <span class="badge badge-active">{"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}</span>
                    <span class="badge badge-active">{"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}</span>
                    <span class="badge badge-active">{"\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}"}</span>
                </div>
            </div>
        }>
        {move || { let _ = profile.get(); Some(view! {
        <div class="profile-header">
            <div class="profile-identity">
                {move || {
                    let cid = canonical_id();
                    let avatar_svg = marble_avatar_svg(&cid, 48);
                    let display_name = petname(&cid);
                    view! {
                        <span class="profile-avatar" inner_html=avatar_svg></span>
                        <div>
                            <h2>{display_name}</h2>
                            <div class="subtitle">
                                {move || profile_data.get().map(|p| {
                                    let user_label = if !p.user_id.is_empty() {
                                        format!("User: {}", p.user_id)
                                    } else {
                                        "Anonymous".to_string()
                                    };
                                    let first_seen_ts = p.first_seen.clone();
                                    let last_seen_ts = p.last_seen.clone();
                                    let device_browser = if !p.last_device.is_empty() || !p.last_browser.is_empty() {
                                        format!("{} \u{00b7} {}", p.last_device, p.last_browser)
                                    } else {
                                        String::new()
                                    };
                                    let last_page = p.last_page.clone();
                                    view! {
                                        <span class="mono">{p.canonical_id.clone()}</span>
                                        " \u{00b7} "
                                        {user_label} " \u{00b7} " {p.tenant_id.clone()}
                                        <div class="subtitle-meta">
                                            "First seen " <RelativeTime timestamp=first_seen_ts />
                                            " \u{00b7} Last seen "
                                            <RelativeTime timestamp=last_seen_ts />
                                            {if !device_browser.is_empty() {
                                                view! { <span>" \u{00b7} " {device_browser}</span> }.into_any()
                                            } else {
                                                view! { <span></span> }.into_any()
                                            }}
                                            {if !last_page.is_empty() {
                                                view! { <span>" \u{00b7} " {last_page}</span> }.into_any()
                                            } else {
                                                view! { <span></span> }.into_any()
                                            }}
                                        </div>
                                    }
                                })}
                            </div>
                        </div>
                    }
                }}
            </div>
            <div class="stats-row">
                <div class="stat-card">
                    <div class="label">"Total Events"</div>
                    <div class="value"><RollingCounter value=Signal::from(total_events) /></div>
                </div>
                <div class="stat-card">
                    <div class="label">"Events (7d)"</div>
                    <div class="value"><RollingCounter value=Signal::from(events_7d) /></div>
                </div>
                <div class="stat-card">
                    <div class="label">"Avg completed session"</div>
                    <div class="value">{move || format_completed_duration(avg_session.get())}</div>
                </div>
                <div class="stat-card">
                    <div class="label">"Country"</div>
                    <div class="value">
                        {move || profile_data.get().map(|p| {
                            let flag = country_flag(&p.last_country);
                            let cname = country_name(&p.last_country);
                            view! {
                                <span class="flag flag-lg">{flag}</span>
                                " "
                                {cname}
                            }
                        })}
                    </div>
                </div>
            </div>
            <div class="stats-row">
                <div class="stat-card">
                    <div class="label">"Page Views"</div>
                    <div class="value"><RollingCounter value=Signal::from(page_views) /></div>
                </div>
                <div class="stat-card">
                    <div class="label">"Clicks"</div>
                    <div class="value"><RollingCounter value=Signal::from(clicks) /></div>
                </div>
                <div class="stat-card">
                    <div class="label">"Logins"</div>
                    <div class="value"><RollingCounter value=Signal::from(logins) /></div>
                </div>
                <div class="stat-card">
                    <div class="label">"Feature Uses"</div>
                    <div class="value"><RollingCounter value=Signal::from(feature_uses) /></div>
                </div>
            </div>
            <div class="section-title">"Top Pages"</div>
            <div class="tag-list">
                {move || {
                    let pages = profile_data.get().map(|p| {
                        p.top_pages.iter().filter(|pg| !pg.is_empty()).cloned().collect::<Vec<_>>()
                    });
                    match pages {
                        Some(pg) if !pg.is_empty() => pg.into_iter().map(|pg| {
                            view! { <span class="badge badge-event">{pg}</span> }
                        }).collect::<Vec<_>>().into_any(),
                        _ => view! { <span class="empty-hint">"None yet"</span> }.into_any(),
                    }
                }}
            </div>
            <div class="section-title">"Top Features"</div>
            <div class="tag-list">
                {move || {
                    let features = profile_data.get().map(|p| {
                        p.top_features.iter().filter(|pg| !pg.is_empty()).cloned().collect::<Vec<_>>()
                    });
                    match features {
                        Some(f) if !f.is_empty() => f.into_iter().map(|f| {
                            view! { <span class="badge badge-active">{f}</span> }
                        }).collect::<Vec<_>>().into_any(),
                        _ => view! { <span class="empty-hint">"None yet"</span> }.into_any(),
                    }
                }}
            </div>
        </div>
        }) }}
        </Suspense>

        <div class="section-title">"Recent Events"</div>
        // Render the feed purely from the route-owned `live_events` signal (seeded
        // from the `events` resource and the live WS stream by the effects above).
        //
        // Previously this read the `events` resource inside <Suspense>. On client-side
        // navigation away before the resource resolved, the late-resolved fragment
        // mounted at the router outlet marker — which by then lived in <main> after the
        // next route's content — and was never disposed, so the timeline bled onto the
        // following page (e.g. /analytics). A <For> over a route-owned signal is torn
        // down synchronously when the route's owner is disposed, so it cannot leak.
        <div class="timeline" aria-live="polite">
            <For
                each=move || live_events.get()
                key=|entry| entry.0.clone()
                let:entry
            >
                <TimelineItemView event=entry.1 is_new=entry.2 />
            </For>
        </div>
        {move || live_events.get().is_empty().then(|| view! {
            <div class="timeline-placeholder"></div>
        })}
    }
}

#[component]
fn TimelineItemView(
    event: EventRow,
    is_new: ArcRwSignal<bool>,
) -> impl IntoView {
    let e = event;
    let event_time = e.event_time.clone();
    let icon_svg = device_svg(&e.device_type);
    let event_href = format!("/events/{}/{}/{}?t={}", e.tenant_id, e.canonical_id, e.event_id, &e.event_time[..10.min(e.event_time.len())]);
    let is_new_class = is_new.clone();

    view! {
        <div
            class=move || if is_new_class.get() { "timeline-item timeline-item-new" } else { "timeline-item" }
            on:animationend=move |_| { is_new.set(false); }
        >
            <A href=event_href>
                <div class="time"><RelativeTime timestamp=event_time /></div>
                <div class="detail">
                    <span class=format!("badge {}", event_type_class(&e.event_type))>{event_type_label(&e.event_type)}</span>
                    " "
                    {e.page_url.clone()}
                    " "
                    <span class="timeline-device">
                        <span class="device-icon active" inner_html=icon_svg></span>
                        {format!(" {} · {}", e.device_type, e.browser)}
                    </span>
                </div>
            </A>
        </div>
    }
}

#[cfg(test)]
mod completed_duration_tests {
    use super::{
        format_completed_duration, merge_timeline, profile_for_route, same_profile,
        ArcRwSignal, EventRow, LiveProfile, TimelineEntry,
    };
    use leptos::prelude::GetUntracked;

    #[test]
    fn shared_profile_and_event_streams_require_tenant_and_person_match() {
        assert!(same_profile("tenant-a", "person", "tenant-a", "person"));
        assert!(!same_profile("tenant-a", "person", "tenant-b", "person"));
        assert!(!same_profile("tenant-a", "person", "tenant-a", "other-person"));
    }

    #[test]
    fn incomplete_and_zero_length_completed_sessions_are_distinct() {
        assert_eq!(format_completed_duration(None), "—");
        assert_eq!(format_completed_duration(Some(0.0)), "0m 0s");
        assert_eq!(format_completed_duration(Some(2.125)), "0m 2s");
        assert_eq!(format_completed_duration(Some(1417.57125)), "23m 38s");
    }

    fn event(id: &str, canonical: &str, tenant: &str, second: u32) -> EventRow {
        serde_json::from_value(serde_json::json!({
            "eventId": id, "eventType": "click", "tenantId": tenant,
            "eventTime": format!("2026-01-01 00:00:{second:02}.000"),
            "canonicalId": canonical, "anonymousId": "a", "userId": "", "pageUrl": "/",
            "deviceType": "mobile", "browser": "Safari", "country": "AU"
        }))
        .expect("event")
    }

    fn live(event: EventRow) -> TimelineEntry {
        (event.event_id.clone(), event, ArcRwSignal::new(true))
    }

    fn profile(tenant: &str, canonical: &str) -> LiveProfile {
        serde_json::from_value(serde_json::json!({
            "tenantId": tenant, "canonicalId": canonical, "totalEvents": 3
        }))
        .expect("profile")
    }

    #[test]
    fn profile_for_route_drops_previous_profile_header() {
        let old = profile("t", "old");
        assert!(profile_for_route(Some(old.clone()), None, "t", "new").is_none());
        assert!(profile_for_route(None, Some(old.clone()), "t", "new").is_none());
        let current = profile("t", "new");
        let shown = profile_for_route(Some(old), Some(current.clone()), "t", "new")
            .expect("current profile");
        assert_eq!(shown.canonical_id, "new");
        assert_eq!(shown.total_events, 3);
    }

    #[test]
    fn stored_history_keeps_live_rows_and_drops_other_profiles() {
        let mut entries = vec![
            live(event("newest", "person", "t", 30)),
            live(event("both", "person", "t", 20)),
            live(event("other", "someone-else", "t", 25)),
        ];
        merge_timeline(
            &mut entries,
            "t",
            "person",
            vec![
                event("both", "person", "t", 20),
                event("older", "person", "t", 10),
                event("older", "person", "t", 10),
                event("stale", "someone-else", "t", 40),
                event("stale-tenant", "person", "other-tenant", 41),
            ],
        );
        let ids: Vec<&str> = entries.iter().map(|(id, _, _)| id.as_str()).collect();
        assert_eq!(ids, ["newest", "both", "older"]);
        assert!(entries[0].2.get_untracked());
        assert!(entries[1].2.get_untracked());
        assert!(!entries[2].2.get_untracked());
    }
}
