use leptos::prelude::*;
use leptos_meta::Title;
use leptos_router::hooks::use_query_map;
use crate::app::{DevMode, Tick};
use crate::server::stats_api::*;
use crate::components::stats_bar::RollingCounter;
use chartml_core::ChartML;
use chartml_core::theme::Theme;
use chartml_chart_cartesian::CartesianRenderer;
use chartml_chart_pie::PieRenderer;
use chartml_chart_metric::MetricRenderer;
use chartml_leptos::{ChartMLChart, ChartMLRef};

fn create_chartml() -> ChartMLRef {
    let mut c = ChartML::new();
    let mut theme = Theme::dark();
    theme.bg = "transparent".into();
    theme.grid = "#2e2e38".into();
    theme.axis_line = "#2e2e38".into();
    theme.text = "#e8e8ec".into();
    theme.text_secondary = "#9898ae".into();
    theme.text_strong = "#e8e8ec".into();
    theme.label_font_family = "DM Sans, sans-serif".into();
    theme.numeric_font_family = "Geist Mono, monospace".into();
    theme.legend_font_family = "DM Sans, sans-serif".into();
    c.set_theme(theme);
    c.set_default_palette(vec![
        "#D4944C".into(),
        "#4A90D9".into(),
        "#9B6DD7".into(),
        "#36B5A0".into(),
        "#D96B8C".into(),
        "#E5C547".into(),
        "#7E92A6".into(),
        "#46BA7E".into(),
    ]);
    c.register_renderer("bar", CartesianRenderer::new());
    c.register_renderer("line", CartesianRenderer::new());
    c.register_renderer("area", CartesianRenderer::new());
    c.register_renderer("pie", PieRenderer::new());
    c.register_renderer("doughnut", PieRenderer::new());
    c.register_renderer("metric", MetricRenderer::new());
    ChartMLRef::new(c)
}

fn humanize_event_type(raw: &str) -> &str {
    match raw {
        "page_view" => "Page View",
        "click" => "Click",
        "signup" => "Sign Up",
        "login" => "Login",
        "feature_used" => "Feature Used",
        _ => raw,
    }
}

/// Hourly buckets arrive from the query API as full UTC timestamps (RFC 3339)
/// because a 24-hour window touches 25 clock hours: the current hour is the
/// same clock hour as the one 24 hours earlier, and ChartML merges bars that
/// share a category label - which is what collapsed the current hour onto the
/// same hour yesterday. The chart window is 24 distinct hours; this turns
/// each timestamp into the viewer's local HH:00 so the current hour is its
/// own bar. Daily and weekly buckets ("Dec 21") are not timestamps and pass
/// through unchanged.
fn format_bucket_label(bucket: &str) -> String {
    let Ok(dt) = chrono::DateTime::parse_from_rfc3339(bucket) else {
        return bucket.to_string();
    };
    #[cfg(feature = "hydrate")]
    {
        // The viewer's timezone only exists in the browser.
        let millis = wasm_bindgen::JsValue::from_f64(dt.timestamp_millis() as f64);
        let date = js_sys::Date::new(&millis);
        return format!("{:02}:00", date.get_hours());
    }
    #[cfg(not(feature = "hydrate"))]
    {
        // Server and test builds have no viewer timezone; UTC keeps the
        // output deterministic.
        format!("{}:00", dt.format("%H"))
    }
}

fn range_label(range: &TimeRange) -> &'static str {
    match range {
        TimeRange::Day => "24h",
        TimeRange::Week => "7d",
        TimeRange::Month => "30d",
        TimeRange::Quarter => "90d",
    }
}

fn range_period_label(range: &TimeRange) -> &'static str {
    match range {
        TimeRange::Day => "last 24 hours",
        TimeRange::Week => "last 7 days",
        TimeRange::Month => "last 30 days",
        TimeRange::Quarter => "last 90 days",
    }
}


fn build_stacked_bar_spec(data: &[GroupedTimeSeriesPoint]) -> String {
    let mut rows_yaml = String::new();
    for pt in data {
        rows_yaml.push_str(&format!(
            "    - bucket: \"{}\"\n      group: \"{}\"\n      value: {}\n",
            format_bucket_label(&pt.bucket), humanize_event_type(&pt.group), pt.value
        ));
    }
    format!(
        r#"type: chart
version: 1
title: ""
data:
  provider: inline
  rows:
{rows_yaml}visualize:
  type: bar
  mode: stacked
  columns: bucket
  rows: value
  marks:
    color: group
  axes:
    rows:
      label: ""
"#
    )
}

fn build_line_spec(data: &[TimeSeriesPoint], y_label: &str) -> String {
    let mut rows_yaml = String::new();
    for pt in data {
        rows_yaml.push_str(&format!(
            "    - bucket: \"{}\"\n      value: {}\n",
            format_bucket_label(&pt.bucket), pt.value
        ));
    }
    format!(
        r#"type: chart
version: 1
title: ""
data:
  provider: inline
  rows:
{rows_yaml}visualize:
  type: line
  columns: bucket
  rows: value
  axes:
    rows:
      label: "{y_label}"
"#
    )
}

fn build_bar_spec(data: &[BreakdownRow]) -> String {
    let mut rows_yaml = String::new();
    for row in data {
        let escaped = row.label.replace('"', "\\\"");
        rows_yaml.push_str(&format!(
            "    - label: \"{escaped}\"\n      value: {}\n",
            row.value
        ));
    }
    format!(
        r#"type: chart
version: 1
title: ""
data:
  provider: inline
  rows:
{rows_yaml}visualize:
  type: bar
  orientation: horizontal
  columns: label
  rows: value
  axes:
    rows:
      label: ""
"#
    )
}

fn build_doughnut_spec(data: &[BreakdownRow]) -> String {
    let mut rows_yaml = String::new();
    for row in data {
        let escaped = row.label.replace('"', "\\\"");
        rows_yaml.push_str(&format!(
            "    - label: \"{escaped}\"\n      value: {}\n",
            row.value
        ));
    }
    format!(
        r#"type: chart
version: 1
title: ""
data:
  provider: inline
  rows:
{rows_yaml}visualize:
  type: doughnut
  columns: label
  rows: value
"#
    )
}

#[component]
pub fn StatsPage() -> impl IntoView {
    let query = use_query_map();
    let initial_range = query.read().get("range").and_then(|r| match r.as_str() {
        "24h" => Some(TimeRange::Day),
        "7d" => Some(TimeRange::Week),
        "30d" => Some(TimeRange::Month),
        "90d" => Some(TimeRange::Quarter),
        _ => None,
    }).unwrap_or(TimeRange::Week);
    let range = RwSignal::new(initial_range);

    let tick = use_context::<Tick>();

    let hourly_tick = move || {
        let t = tick.map(|t| t.0.get()).unwrap_or(0) / 3600;
        (t, range.get())
    };

    let events_data = Resource::new(hourly_tick, |(_t, range)| get_events_over_time(range));
    let users_data = Resource::new(hourly_tick, |(_t, range)| get_users_over_time(range));
    let sessions_data = Resource::new(hourly_tick, |(_t, range)| get_sessions_over_time(range));
    let duration_data = Resource::new(hourly_tick, |(_t, range)| get_avg_session_duration(range));
    let pages_data = Resource::new(hourly_tick, |(_t, range)| get_top_pages(range));
    let devices_data = Resource::new(hourly_tick, |(_t, range)| get_device_breakdown(range));
    let browsers_data = Resource::new(hourly_tick, |(_t, range)| get_browser_breakdown(range));
    let countries_data = Resource::new(hourly_tick, |(_t, range)| get_country_breakdown(range));
    let summary_data = Resource::new(
        move || (tick.map(|t| t.0.get()).unwrap_or(0), range.get()),
        |(_tick, range)| get_analytics_summary(range),
    );

    let dev = expect_context::<DevMode>();

    // Clear stats when time range changes
    Effect::new(move || {
        let _ = range.get();
        dev.query_stats.set(Vec::new());
    });

    // Collect stats from all resources
    Effect::new(move || {
        if let Some(Ok(result)) = events_data.get() {
            dev.query_stats.update(|s| s.extend(result.stats));
        }
    });
    Effect::new(move || {
        if let Some(Ok(result)) = users_data.get() {
            dev.query_stats.update(|s| s.extend(result.stats));
        }
    });
    Effect::new(move || {
        if let Some(Ok(result)) = sessions_data.get() {
            dev.query_stats.update(|s| s.extend(result.stats));
        }
    });
    Effect::new(move || {
        if let Some(Ok(result)) = duration_data.get() {
            dev.query_stats.update(|s| s.extend(result.stats));
        }
    });
    Effect::new(move || {
        if let Some(Ok(result)) = pages_data.get() {
            dev.query_stats.update(|s| s.extend(result.stats));
        }
    });
    Effect::new(move || {
        if let Some(Ok(result)) = devices_data.get() {
            dev.query_stats.update(|s| s.extend(result.stats));
        }
    });
    Effect::new(move || {
        if let Some(Ok(result)) = browsers_data.get() {
            dev.query_stats.update(|s| s.extend(result.stats));
        }
    });
    Effect::new(move || {
        if let Some(Ok(result)) = countries_data.get() {
            dev.query_stats.update(|s| s.extend(result.stats));
        }
    });

    let summary_users = RwSignal::new(0u64);
    let summary_sessions = RwSignal::new(0u64);
    let summary_events = RwSignal::new(0u64);
    let summary_dur_min = RwSignal::new(0u64);
    let summary_dur_sec = RwSignal::new(0u64);
    let summary_eps_whole = RwSignal::new(0u64);
    let summary_eps_tenth = RwSignal::new(0u64);
    let summary_loaded = RwSignal::new(false);

    Effect::new(move || {
        if let Some(Ok(result)) = summary_data.get() {
            dev.query_stats.update(|s| s.extend(result.stats.clone()));
            let s = &result.data;
            summary_users.set(s.users);
            summary_sessions.set(s.sessions);
            summary_events.set(s.events);
            let total_sec = s.avg_duration_sec.round() as u64;
            summary_dur_min.set(total_sec / 60);
            summary_dur_sec.set(total_sec % 60);
            let eps_x10 = (s.events_per_session * 10.0).round() as u64;
            summary_eps_whole.set(eps_x10 / 10);
            summary_eps_tenth.set(eps_x10 % 10);
            if !summary_loaded.get_untracked() {
                summary_loaded.set(true);
            }
        }
    });

    let ranges = [TimeRange::Day, TimeRange::Week, TimeRange::Month, TimeRange::Quarter];

    view! {
        <Title text="Analytics — Arcstream"/>
        <div class="stats-header">
            <h2>"Live Analytics"</h2>
            <div class="range-selector">
                {ranges.into_iter().map(|r| {
                    let label = range_label(&r);
                    let r_clone = r.clone();
                    view! {
                        <button
                            class:active=move || range.get() == r_clone
                            on:click={
                                let r = r.clone();
                                move |_| {
                                    range.set(r.clone());
                                    #[cfg(feature = "hydrate")]
                                    {
                                        let param = match r {
                                            TimeRange::Day => "24h",
                                            TimeRange::Week => "7d",
                                            TimeRange::Month => "30d",
                                            TimeRange::Quarter => "90d",
                                        };
                                        let nav = leptos_router::hooks::use_navigate();
                                        nav(&format!("/analytics?range={param}"), Default::default());
                                    }
                                }
                            }
                        >
                            {label}
                        </button>
                    }
                }).collect::<Vec<_>>()}
            </div>
        </div>

        <div class="live-callout">
            <span class="live-dot"></span>
            "Every chart is answered live by FlareDB, from events that came through Kascada and Koral seconds ago."
        </div>

        <div class="metric-cards">
            <div class="metric-card">
                <div class="metric-label">"Events"</div>
                <div class="metric-value">
                    {move || if summary_loaded.get() {
                        view! { <RollingCounter value=Signal::from(summary_events) /> }.into_any()
                    } else {
                        view! { <span>"\u{2014}"</span> }.into_any()
                    }}
                </div>
                <div class="metric-subtitle">{move || range_period_label(&range.get())}</div>
            </div>
            <div class="metric-card">
                <div class="metric-label">"Sessions"</div>
                <div class="metric-value">
                    {move || if summary_loaded.get() {
                        view! { <RollingCounter value=Signal::from(summary_sessions) /> }.into_any()
                    } else {
                        view! { <span>"\u{2014}"</span> }.into_any()
                    }}
                </div>
                <div class="metric-subtitle">{move || range_period_label(&range.get())}</div>
            </div>
            <div class="metric-card">
                <div class="metric-label">"Users"</div>
                <div class="metric-value">
                    {move || if summary_loaded.get() {
                        view! { <RollingCounter value=Signal::from(summary_users) /> }.into_any()
                    } else {
                        view! { <span>"\u{2014}"</span> }.into_any()
                    }}
                </div>
                <div class="metric-subtitle">{move || range_period_label(&range.get())}</div>
            </div>
            <div class="metric-card">
                <div class="metric-label">"Avg Duration"</div>
                <div class="metric-value">
                    {move || if summary_loaded.get() {
                        view! {
                            <RollingCounter value=Signal::from(summary_dur_min) />
                            "m "
                            <RollingCounter value=Signal::from(summary_dur_sec) />
                            "s"
                        }.into_any()
                    } else {
                        view! { <span>"\u{2014}"</span> }.into_any()
                    }}
                </div>
                <div class="metric-subtitle">{move || range_period_label(&range.get())}</div>
            </div>
            <div class="metric-card">
                <div class="metric-label">"Events / Session"</div>
                <div class="metric-value">
                    {move || if summary_loaded.get() {
                        view! {
                            <RollingCounter value=Signal::from(summary_eps_whole) />
                            "."
                            <RollingCounter value=Signal::from(summary_eps_tenth) />
                        }.into_any()
                    } else {
                        view! { <span>"\u{2014}"</span> }.into_any()
                    }}
                </div>
                <div class="metric-subtitle">{move || range_period_label(&range.get())}</div>
            </div>
        </div>

        <div class="charts-grid">
            <div class="chart-panel span-2">
                <Suspense fallback=move || view! { <div class="chart-loading"></div> }>
                    {move || {
                        events_data.get().map(|result| {
                            match result {
                                Ok(ws) if !ws.data.is_empty() => {
                                    let spec = build_stacked_bar_spec(&ws.data);
                                    view! { <ChartPanel title="Events" spec /> }.into_any()
                                }
                                _ => view! { <div class="chart-empty">"No data"</div> }.into_any(),
                            }
                        })
                    }}
                </Suspense>
            </div>

            <div class="chart-panel">
                <Suspense fallback=move || view! { <div class="chart-loading"></div> }>
                    {move || {
                        users_data.get().map(|result| {
                            match result {
                                Ok(ws) if !ws.data.is_empty() => {
                                    let spec = build_line_spec(&ws.data, "");
                                    view! { <ChartPanel title="Active Users" spec /> }.into_any()
                                }
                                _ => view! { <div class="chart-empty">"No data"</div> }.into_any(),
                            }
                        })
                    }}
                </Suspense>
            </div>

            <div class="chart-panel">
                <Suspense fallback=move || view! { <div class="chart-loading"></div> }>
                    {move || {
                        sessions_data.get().map(|result| {
                            match result {
                                Ok(ws) if !ws.data.is_empty() => {
                                    let spec = build_line_spec(&ws.data, "");
                                    view! { <ChartPanel title="Sessions" spec /> }.into_any()
                                }
                                _ => view! { <div class="chart-empty">"No data"</div> }.into_any(),
                            }
                        })
                    }}
                </Suspense>
            </div>

            <div class="chart-panel">
                <Suspense fallback=move || view! { <div class="chart-loading"></div> }>
                    {move || {
                        duration_data.get().map(|result| {
                            match result {
                                Ok(ws) if !ws.data.is_empty() => {
                                    let spec = build_line_spec(&ws.data, "seconds");
                                    view! { <ChartPanel title="Avg Session Duration" spec /> }.into_any()
                                }
                                _ => view! { <div class="chart-empty">"No data"</div> }.into_any(),
                            }
                        })
                    }}
                </Suspense>
            </div>

            <div class="chart-panel">
                <Suspense fallback=move || view! { <div class="chart-loading"></div> }>
                    {move || {
                        devices_data.get().map(|result| {
                            match result {
                                Ok(ws) if !ws.data.is_empty() => {
                                    let spec = build_doughnut_spec(&ws.data);
                                    view! { <ChartPanel title="Devices" spec /> }.into_any()
                                }
                                _ => view! { <div class="chart-empty">"No data"</div> }.into_any(),
                            }
                        })
                    }}
                </Suspense>
            </div>

            <div class="chart-panel span-2">
                <Suspense fallback=move || view! { <div class="chart-loading"></div> }>
                    {move || {
                        pages_data.get().map(|result| {
                            match result {
                                Ok(ws) if !ws.data.is_empty() => {
                                    let spec = build_bar_spec(&ws.data);
                                    view! { <ChartPanel title="Top Pages" spec /> }.into_any()
                                }
                                _ => view! { <div class="chart-empty">"No data"</div> }.into_any(),
                            }
                        })
                    }}
                </Suspense>
            </div>

            <div class="chart-panel">
                <Suspense fallback=move || view! { <div class="chart-loading"></div> }>
                    {move || {
                        browsers_data.get().map(|result| {
                            match result {
                                Ok(ws) if !ws.data.is_empty() => {
                                    let spec = build_doughnut_spec(&ws.data);
                                    view! { <ChartPanel title="Browsers" spec /> }.into_any()
                                }
                                _ => view! { <div class="chart-empty">"No data"</div> }.into_any(),
                            }
                        })
                    }}
                </Suspense>
            </div>

            <div class="chart-panel">
                <Suspense fallback=move || view! { <div class="chart-loading"></div> }>
                    {move || {
                        countries_data.get().map(|result| {
                            match result {
                                Ok(ws) if !ws.data.is_empty() => {
                                    let spec = build_bar_spec(&ws.data);
                                    view! { <ChartPanel title="Top Countries" spec /> }.into_any()
                                }
                                _ => view! { <div class="chart-empty">"No data"</div> }.into_any(),
                            }
                        })
                    }}
                </Suspense>
            </div>
        </div>
    }
}

#[component]
fn ChartPanel(title: &'static str, spec: String) -> impl IntoView {
    let chartml = create_chartml();
    let spec_signal = Signal::derive(move || spec.clone());
    view! {
        <h3 class="chart-title">{title}</h3>
        <ChartMLChart spec=spec_signal chartml=chartml />
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chartml_core::element::ChartElement;

    #[test]
    fn chart_specs_keep_api_order_and_duplicate_week_labels() {
        let series = [
            TimeSeriesPoint { bucket: "Dec 21".into(), value: 1.0 },
            TimeSeriesPoint { bucket: "Dec 28".into(), value: 2.0 },
            TimeSeriesPoint { bucket: "Jan 04".into(), value: 3.0 },
            TimeSeriesPoint { bucket: "Jan 04".into(), value: 4.0 },
        ];
        let line = build_line_spec(&series, "");
        let first = line.find("bucket: \"Dec 21\"").unwrap();
        let second = line.find("bucket: \"Dec 28\"").unwrap();
        let third = line.find("bucket: \"Jan 04\"").unwrap();
        let fourth = line.rfind("bucket: \"Jan 04\"").unwrap();
        assert!(first < second && second < third && third < fourth, "{line}");
        assert_eq!(line.matches("bucket: \"Jan 04\"").count(), 2, "{line}");

        let grouped = [
            GroupedTimeSeriesPoint { bucket: "Dec 21".into(), group: "page_view".into(), value: 1.0 },
            GroupedTimeSeriesPoint { bucket: "Dec 28".into(), group: "page_view".into(), value: 2.0 },
            GroupedTimeSeriesPoint { bucket: "Jan 04".into(), group: "page_view".into(), value: 3.0 },
            GroupedTimeSeriesPoint { bucket: "Jan 04".into(), group: "click".into(), value: 4.0 },
        ];
        let stacked = build_stacked_bar_spec(&grouped);
        let first = stacked.find("bucket: \"Dec 21\"").unwrap();
        let second = stacked.find("bucket: \"Dec 28\"").unwrap();
        let third = stacked.find("bucket: \"Jan 04\"\n      group: \"Page View\"").unwrap();
        let fourth = stacked.find("bucket: \"Jan 04\"\n      group: \"Click\"").unwrap();
        assert!(first < second && second < third && third < fourth, "{stacked}");
    }

    /// Every spec the Analytics page builds renders with the real library, at
    /// the 400px height `.chart-panel` in main.css reserves room for.
    #[test]
    fn every_chart_spec_renders_at_the_height_its_panel_reserves() {
        let series = [TimeSeriesPoint { bucket: "2026-01-01".into(), value: 3.0 }];
        let grouped = [GroupedTimeSeriesPoint {
            bucket: "2026-01-01".into(),
            group: "page_view".into(),
            value: 3.0,
        }];
        let breakdown = [BreakdownRow { label: "/docs".into(), value: 3.0 }];
        let chartml = create_chartml();
        for spec in [
            build_stacked_bar_spec(&grouped),
            build_line_spec(&series, "seconds"),
            build_bar_spec(&breakdown),
            build_doughnut_spec(&breakdown),
        ] {
            match chartml.render_from_yaml(&spec) {
                Ok(ChartElement::Svg { height, .. }) => assert_eq!(height, Some(400.0), "{spec}"),
                other => panic!("{spec}\nrendered {other:?}"),
            }
        }
    }

    /// Hourly buckets are full UTC timestamps from the query API (a 24h
    /// window touches 25 clock hours and ChartML merges equal category
    /// labels). The specs must carry HH:00 labels, one per distinct hour,
    /// so the current hour is its own bar. Native builds have no viewer
    /// timezone and format in UTC; the browser build (hydrate) uses the JS
    /// Date and the viewer's timezone.
    #[test]
    fn hourly_timestamp_buckets_become_hour_labels() {
        let series = [
            TimeSeriesPoint { bucket: "2026-12-31T13:00:00Z".into(), value: 1.0 },
            TimeSeriesPoint { bucket: "2026-12-31T14:00:00Z".into(), value: 2.0 },
        ];
        let line = build_line_spec(&series, "");
        assert!(line.contains("bucket: \"13:00\""), "{line}");
        assert!(line.contains("bucket: \"14:00\""), "{line}");
        assert!(!line.contains("2026-12-31"), "{line}");

        let grouped = [GroupedTimeSeriesPoint {
            bucket: "2026-12-31T14:00:00Z".into(),
            group: "click".into(),
            value: 3.0,
        }];
        let stacked = build_stacked_bar_spec(&grouped);
        assert!(stacked.contains("bucket: \"14:00\""), "{stacked}");
        assert!(!stacked.contains("2026-12-31"), "{stacked}");
    }

    /// Daily and weekly buckets are not timestamps and pass through
    /// unchanged - the hourly fix must not touch them.
    #[test]
    fn daily_buckets_pass_through_unchanged() {
        let series = [TimeSeriesPoint { bucket: "Dec 21".into(), value: 1.0 }];
        let line = build_line_spec(&series, "");
        assert!(line.contains("bucket: \"Dec 21\""), "{line}");

        let grouped = [GroupedTimeSeriesPoint {
            bucket: "Dec 21".into(),
            group: "page_view".into(),
            value: 1.0,
        }];
        let stacked = build_stacked_bar_spec(&grouped);
        assert!(stacked.contains("bucket: \"Dec 21\""), "{stacked}");
    }
}
