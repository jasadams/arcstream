use leptos::prelude::*;
use leptos_meta::Title;
use leptos_router::components::A;
use crate::app::Tick;
use crate::components::engines::{Engine, ENGINES, FLAREDB, KASCADA, KORAL};
use crate::components::pipeline::{particles_svg, DiagramDefs, Pipeline};
use crate::components::stats_bar::RollingCounter;
use crate::server::api::get_dashboard_stats;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ArchNode {
    Producer,
    Kascada,
    Koral,
    FlareDB,
    QueryApi,
    Dashboard,
}

impl ArchNode {
    fn title(&self) -> &'static str {
        match self {
            Self::Producer => "Event Producer",
            Self::Kascada => "Kascada",
            Self::Koral => "Koral",
            Self::FlareDB => "FlareDB",
            Self::QueryApi => "Query API",
            Self::Dashboard => "Dashboard",
        }
    }

    fn engine(&self) -> Option<&'static Engine> {
        match self {
            Self::Kascada => Some(&KASCADA),
            Self::Koral => Some(&KORAL),
            Self::FlareDB => Some(&FLAREDB),
            Self::Producer | Self::QueryApi | Self::Dashboard => None,
        }
    }

    /// What it does in Arcstream.
    fn description(&self) -> &'static str {
        match self {
            Self::Producer => "Generates simulated clickstream traffic for multiple tenants: page views, clicks, signups, logins and feature usage. Behavioral personas create different session lengths and return patterns.",
            Self::Kascada => "The Kafka-compatible event log between every step. It carries raw events, identified events, identity merges, session summaries and profile updates.",
            Self::Koral => "Five SQL jobs resolve identities, publish identified events, report merges, summarise sessions and maintain profiles.",
            Self::FlareDB => "The analytics database. It loads identified events, profile updates and session summaries from Kascada and answers the SQL queries behind the Query API.",
            Self::QueryApi => "The GraphQL service. It answers queries with SQL on FlareDB. For live updates it reads the unified-events and profile-updates topics itself and pushes new records to subscribed browsers over WebSockets, without waiting for FlareDB.",
            Self::Dashboard => "The interface you are viewing combines server-rendered HTML with WebAssembly hydration. It gets its data from the Query API and subscribes to it for live updates.",
        }
    }

    fn points(&self) -> &'static [(&'static str, &'static str)] {
        match self {
            Self::Producer => &[
                ("Behavioral Personas", "Different activity patterns drive session length, page depth and return frequency"),
                ("Multiple Tenants", "Each event carries a tenant identifier through identity resolution and aggregation"),
                ("Simulated Traffic", "The public demo uses generated data"),
            ],
            Self::Kascada => KASCADA.features,
            Self::Koral => KORAL.features,
            Self::FlareDB => FLAREDB.features,
            Self::QueryApi => &[
                ("Typed GraphQL", "Queries expose tenants, profiles, event histories and dashboard statistics"),
                ("WebSocket Subscriptions", "Live events, profile changes and the topic samples on this page use graphql-transport-ws"),
                ("Single Backend", "Every demo analytics query is answered by FlareDB"),
            ],
            Self::Dashboard => &[
                ("SSR + WASM", "Server-rendered pages hydrate for browser interactivity"),
                ("Reactive Signals", "Signals update views as data arrives"),
                ("Live or Paused", "Freeze profiles and events while inspecting them"),
            ],
        }
    }
}

const DECISIONS: &[(&str, &str, &str)] = &[
    (
        "The pipeline is SQL",
        "Every transformation is a Koral SQL file",
        "Arcstream's rules live in the SQL files in deploy/koral, and Koral runs them, keeping state tables and event-time windows. Click a job in the detailed pipeline to read the SQL it runs.",
    ),
    (
        "One job per step",
        "Jobs share data only through Kascada topics",
        "Each Koral job runs in its own container and checkpoints to its own volume, so one can be restarted without restarting the others.",
    ),
    (
        "FlareDB for analytics",
        "One backend for profiles, events and session queries",
        "The Query API reads FlareDB's three tables with SQL. Profiles are upserted by tenant and canonical ID, so a query sees each user's latest version.",
    ),
    (
        "At-least-once delivery",
        "A crash can repeat events; nothing hides that",
        "After a restart a job continues from its last checkpoint, so some events reach unified-events twice. Profiles then count them twice, FlareDB's events table keeps both copies, and a session summary can be published more than once.",
    ),
    (
        "Live updates from the topics",
        "New data reaches browsers without waiting for a query",
        "The Query API reads unified-events and profile-updates itself and pushes them to subscribed browsers over WebSockets. Live tables can be paused while you inspect them.",
    ),
];

const REST_OF_STACK: &[(&str, &str)] = &[
    ("Event Producer", "tokio"),
    ("Query API", "axum, async-graphql"),
    ("Dashboard", "Leptos, server-rendered then WebAssembly in the browser"),
];

/// Measured in the 90-day load test.
const PROOF: &[(&str, &str)] = &[
    ("123 million", "events through the whole pipeline in our 90-day load test"),
    ("81,000", "events a second, loaded and acknowledged"),
    ("1", "Mac running all of it"),
];

const P1: &str = "M140,155 L190,155";
const P2: &str = "M310,155 L360,155";
const P3: &str = "M505,155 L555,155";
const P4: &str = "M685,155 L735,155";
const P5: &str = "M865,155 L915,155";

fn overview_particles() -> String {
    particles_svg([P1, P2, P3, P4, P5].map(|path| (path, 1.8, 2)))
}

fn capitalised(text: &str) -> String {
    let mut rest = text.chars();
    rest.next().into_iter().flat_map(char::to_uppercase).chain(rest).collect()
}

#[component]
pub fn AboutPage() -> impl IntoView {
    let active = RwSignal::new(None::<ArchNode>);
    let expanded = RwSignal::new(None::<usize>);
    let particles = overview_particles();

    // Live Pulse Bar: periodic stats refresh using Tick context
    let tick = use_context::<Tick>();
    let stats = Resource::new(
        move || tick.map(|t| t.0.get()).unwrap_or(0),
        |_| get_dashboard_stats(),
    );

    let total_users = RwSignal::new(0u64);
    let total_events = RwSignal::new(0u64);
    let events_per_sec = RwSignal::new(0u64);
    let prev_snapshot = RwSignal::new(None::<(u64, f64)>);
    let rate_samples = StoredValue::new(std::collections::VecDeque::<f64>::with_capacity(10));
    let pulse_loaded = RwSignal::new(false);

    Effect::new(move || {
        if let Some(Ok(result)) = stats.get() {
            let s = &result.data;
            total_users.set(s.total_users);

            #[cfg(feature = "hydrate")]
            {
                let now = web_sys::window()
                    .and_then(|w| w.performance())
                    .map(|p| p.now())
                    .unwrap_or(0.0);
                if let Some((prev_events, prev_time)) = prev_snapshot.get_untracked() {
                    let elapsed_secs = (now - prev_time) / 1000.0;
                    if elapsed_secs > 0.0 {
                        let diff = s.total_events.saturating_sub(prev_events);
                        let sample = diff as f64 / elapsed_secs;
                        rate_samples.update_value(|buf| {
                            if buf.len() >= 10 {
                                buf.pop_front();
                            }
                            buf.push_back(sample);
                        });
                        let avg = rate_samples.with_value(|buf| {
                            if buf.is_empty() { 0.0 } else { buf.iter().sum::<f64>() / buf.len() as f64 }
                        });
                        events_per_sec.set(avg.round() as u64);
                    }
                }
                prev_snapshot.set(Some((s.total_events, now)));
            }

            #[cfg(not(feature = "hydrate"))]
            {
                let _ = &prev_snapshot;
                let _ = &rate_samples;
            }

            total_events.set(s.total_events);

            if !pulse_loaded.get_untracked() {
                pulse_loaded.set(true);
            }
        }
    });

    let toggle = move |node: ArchNode| {
        active.update(|a| *a = if *a == Some(node) { None } else { Some(node) })
    };

    view! {
        <Title text="Architecture — Arcstream"/>
        <div class="about-page">
            <DiagramDefs />
            <div class="pulse-bar">
                <div class="pulse-metric">
                    <span class="pulse-dot"></span>
                    <span class="pulse-value">
                        {move || if pulse_loaded.get() {
                            view! { <RollingCounter value=Signal::from(events_per_sec) /> }.into_any()
                        } else {
                            view! { <span>"\u{2014}"</span> }.into_any()
                        }}
                    </span>
                    <span class="pulse-label">"Events/sec"</span>
                </div>
                <div class="pulse-metric">
                    <span class="pulse-dot"></span>
                    <span class="pulse-value">
                        {move || if pulse_loaded.get() {
                            view! { <RollingCounter value=Signal::from(total_users) /> }.into_any()
                        } else {
                            view! { <span>"\u{2014}"</span> }.into_any()
                        }}
                    </span>
                    <span class="pulse-label">"Total Profiles"</span>
                </div>
                <div class="pulse-metric">
                    <span class="pulse-dot"></span>
                    <span class="pulse-value">
                        {move || if pulse_loaded.get() {
                            view! { <RollingCounter value=Signal::from(total_events) /> }.into_any()
                        } else {
                            view! { <span>"\u{2014}"</span> }.into_any()
                        }}
                    </span>
                    <span class="pulse-label">"Total Events"</span>
                </div>
            </div>

            <div class="about-hero">
                <span class="about-badge">"REFERENCE ARCHITECTURE"</span>
                <h2 class="about-title">"A real-time customer data platform, built entirely in Rust"</h2>
                <p class="about-desc">
                    "Kascada carries the events, Koral transforms them in plain SQL, and FlareDB "
                    "answers the queries. No JVM, no ZooKeeper, no cluster to babysit. Click around: "
                    "everything here is running live."
                </p>
                <p class="about-hint">"Click any component to explore"</p>
            </div>

            <div class="about-diagram">
                <svg viewBox="0 45 1060 220" class="arch-svg">
                    <rect y="45" width="1060" height="220" fill="url(#arch-dots)" />

                    <path d=P1 class="pipe-base" />
                    <path d=P2 class="pipe-base" />
                    <path d=P3 class="pipe-base" />
                    <path d=P4 class="pipe-base" />
                    <path d=P5 class="pipe-base" />

                    <path d=P1 class="pipe-flow" />
                    <path d=P2 class="pipe-flow" />
                    <path d=P3 class="pipe-flow" />
                    <path d=P4 class="pipe-flow" />
                    <path d=P5 class="pipe-flow" />

                    <g inner_html=particles.clone() style="pointer-events:none" />

                    <g class="arch-node"
                       class:active=move || active.get() == Some(ArchNode::Producer)
                       role="button"
                       tabindex="0"
                       aria-label=ArchNode::Producer.title()
                       aria-expanded=move || (active.get() == Some(ArchNode::Producer)).to_string()
                       on:keydown=move |event| {
                           let key = event.key();
                           if key == "Enter" || key == " " {
                               event.prevent_default();
                               toggle(ArchNode::Producer);
                           }
                       }
                       on:click=move |_| toggle(ArchNode::Producer)>
                        <rect x="15" y="130" width="125" height="50" rx="8" class="arch-rect" />
                        <text x="77" y="152" class="arch-label">"Event Producer"</text>
                        <text x="77" y="168" class="arch-sublabel">"Simulated traffic"</text>
                    </g>

                    <g class="arch-node"
                       class:active=move || active.get() == Some(ArchNode::Kascada)
                       role="button"
                       tabindex="0"
                       aria-label=ArchNode::Kascada.title()
                       aria-expanded=move || (active.get() == Some(ArchNode::Kascada)).to_string()
                       on:keydown=move |event| {
                           let key = event.key();
                           if key == "Enter" || key == " " {
                               event.prevent_default();
                               toggle(ArchNode::Kascada);
                           }
                       }
                       on:click=move |_| toggle(ArchNode::Kascada)>
                        <rect x="190" y="130" width="120" height="50" rx="8" class="arch-rect" />
                        <text x="250" y="152" class="arch-label">"Kascada"</text>
                        <text x="250" y="168" class="arch-sublabel">"Kafka-compatible"</text>
                    </g>

                    <g class="arch-node"
                       class:active=move || active.get() == Some(ArchNode::Koral)
                       role="button"
                       tabindex="0"
                       aria-label=ArchNode::Koral.title()
                       aria-expanded=move || (active.get() == Some(ArchNode::Koral)).to_string()
                       on:keydown=move |event| {
                           let key = event.key();
                           if key == "Enter" || key == " " {
                               event.prevent_default();
                               toggle(ArchNode::Koral);
                           }
                       }
                       on:click=move |_| toggle(ArchNode::Koral)>
                        <rect x="360" y="75" width="145" height="160" rx="8" class="arch-rect" />
                        <text x="432" y="98" class="arch-label">"Koral"</text>
                        <line x1="378" y1="108" x2="487" y2="108" class="arch-divider" />
                        <text x="432" y="129" class="arch-job">"Identity Resolution"</text>
                        <text x="432" y="150" class="arch-job">"Unified Events"</text>
                        <text x="432" y="171" class="arch-job">"Identity Merges"</text>
                        <text x="432" y="192" class="arch-job">"Sessionization"</text>
                        <text x="432" y="213" class="arch-job">"Profile Updater"</text>
                    </g>

                    <g class="arch-node"
                       class:active=move || active.get() == Some(ArchNode::FlareDB)
                       role="button"
                       tabindex="0"
                       aria-label=ArchNode::FlareDB.title()
                       aria-expanded=move || (active.get() == Some(ArchNode::FlareDB)).to_string()
                       on:keydown=move |event| {
                           let key = event.key();
                           if key == "Enter" || key == " " {
                               event.prevent_default();
                               toggle(ArchNode::FlareDB);
                           }
                       }
                       on:click=move |_| toggle(ArchNode::FlareDB)>
                        <rect x="555" y="130" width="130" height="50" rx="8" class="arch-rect" />
                        <text x="620" y="152" class="arch-label">"FlareDB"</text>
                        <text x="620" y="168" class="arch-sublabel">"Star-tree OLAP"</text>
                    </g>

                    <g class="arch-node"
                       class:active=move || active.get() == Some(ArchNode::QueryApi)
                       role="button"
                       tabindex="0"
                       aria-label=ArchNode::QueryApi.title()
                       aria-expanded=move || (active.get() == Some(ArchNode::QueryApi)).to_string()
                       on:keydown=move |event| {
                           let key = event.key();
                           if key == "Enter" || key == " " {
                               event.prevent_default();
                               toggle(ArchNode::QueryApi);
                           }
                       }
                       on:click=move |_| toggle(ArchNode::QueryApi)>
                        <rect x="735" y="130" width="130" height="50" rx="8" class="arch-rect" />
                        <text x="800" y="152" class="arch-label">"Query API"</text>
                        <text x="800" y="168" class="arch-sublabel">"GraphQL + WS"</text>
                    </g>

                    <g class="arch-node"
                       class:active=move || active.get() == Some(ArchNode::Dashboard)
                       role="button"
                       tabindex="0"
                       aria-label=ArchNode::Dashboard.title()
                       aria-expanded=move || (active.get() == Some(ArchNode::Dashboard)).to_string()
                       on:keydown=move |event| {
                           let key = event.key();
                           if key == "Enter" || key == " " {
                               event.prevent_default();
                               toggle(ArchNode::Dashboard);
                           }
                       }
                       on:click=move |_| toggle(ArchNode::Dashboard)>
                        <rect x="915" y="130" width="130" height="50" rx="8" class="arch-rect" />
                        <text x="980" y="152" class="arch-label">"Dashboard"</text>
                        <text x="980" y="168" class="arch-sublabel">"Leptos + WASM"</text>
                    </g>
                </svg>
            </div>

            {move || active.get().map(|node| view! {
                <div class="node-detail">
                    <div class="node-detail-header">
                        <div>
                            <h3 class="node-detail-title">{node.title()}</h3>
                            <p class="node-detail-desc">
                                {node.engine().map_or(node.description(), |engine| engine.pitch)}
                            </p>
                        </div>
                        <button class="node-detail-close"
                                on:click=move |_| active.set(None)>
                            "\u{2715}"
                        </button>
                    </div>
                    <div class="node-detail-grid">
                        {node.points().iter().map(|(t, d)| view! {
                            <div class="detail-point">
                                <div class="detail-point-title">{*t}</div>
                                <div class="detail-point-text">{capitalised(d)}</div>
                            </div>
                        }).collect::<Vec<_>>()}
                    </div>
                    {node.engine().map(|_| view! {
                        <p class="node-detail-role">
                            <strong>"In Arcstream: "</strong>{node.description()}
                        </p>
                    })}
                </div>
            })}

            <div class="install-section">
                <span class="install-label">"Run it yourself"</span>
                <code class="install-cmd">"curl -fsSL https://raw.githubusercontent.com/jasadams/arcstream/main/deploy/install.sh | bash"</code>
                {
                    let copied = RwSignal::new(false);
                    view! {
                        <button class=move || if copied.get() { "install-copy copied" } else { "install-copy" }
                                on:click=move |_| {
                                    #[cfg(feature = "hydrate")]
                                    {
                                        use wasm_bindgen::prelude::*;
                                        let cmd = "curl -fsSL https://raw.githubusercontent.com/jasadams/arcstream/main/deploy/install.sh | bash";
                                        if let Some(window) = web_sys::window() {
                                            let clipboard = window.navigator().clipboard();
                                            let _ = clipboard.write_text(cmd);
                                            copied.set(true);
                                            let cb = Closure::once(move || { copied.set(false); });
                                            let _ = window.set_timeout_with_callback_and_timeout_and_arguments_0(
                                                cb.as_ref().unchecked_ref(),
                                                2_000,
                                            );
                                            cb.forget();
                                        }
                                    }
                                }>
                            {move || if copied.get() { "Copied!" } else { "Copy" }}
                        </button>
                    }
                }
            </div>

            <div class="see-live-link">
                <A href="/profiles">"See live data \u{2192}"</A>
            </div>

            <div class="about-section">
                <h2>"The engines"</h2>
                <div class="engine-grid">
                    {ENGINES.iter().map(|engine| view! {
                        <div class="engine-card">
                            <h3 class="engine-name">{engine.name}</h3>
                            <div class="engine-role">{engine.role}</div>
                            <p class="engine-pitch">{engine.pitch}</p>
                            <ul class="engine-features">
                                {engine.features.iter().map(|(lead, text)| view! {
                                    <li><strong>{*lead}</strong>": "{*text}</li>
                                }).collect::<Vec<_>>()}
                            </ul>
                            <a class="engine-link" href=engine.url target="_blank" rel="noopener">"View on GitHub"</a>
                        </div>
                    }).collect::<Vec<_>>()}
                </div>
                <div class="pulse-bar proof-strip">
                    {PROOF.iter().map(|(figure, label)| view! {
                        <div class="pulse-metric">
                            <span class="pulse-value">{*figure}</span>
                            <span class="pulse-label">{*label}</span>
                        </div>
                    }).collect::<Vec<_>>()}
                </div>
                <p class="proof-note">
                    "Generated traffic: 123,362,121 events over 90 simulated days, loaded in "
                    "25 minutes. Processing carried on after loading."
                </p>
            </div>

            <div class="about-section">
                <h2>"The rest of the stack"</h2>
                <div class="tech-grid">
                    {REST_OF_STACK.iter().map(|(name, detail)| view! {
                        <div class="tech-card">
                            <div class="tech-name">{*name}</div>
                            <div class="tech-detail">{*detail}</div>
                        </div>
                    }).collect::<Vec<_>>()}
                </div>
            </div>

            <div class="about-section">
                <h2>"Design Decisions"</h2>
                <div class="decisions-list">
                    {DECISIONS.iter().enumerate().map(|(i, (title, summary, detail))| {
                        let is_open = move || expanded.get() == Some(i);
                        view! {
                            <div class="decision-card" class:expanded=is_open>
                                <button class="decision-header"
                                        on:click=move |_| expanded.update(|e| *e = if *e == Some(i) { None } else { Some(i) })>
                                    <div>
                                        <div class="decision-title">{*title}</div>
                                        <div class="decision-summary">{*summary}</div>
                                    </div>
                                    <span class="decision-chevron">{"\u{203a}"}</span>
                                </button>
                                {move || is_open().then(|| view! {
                                    <div class="decision-content">
                                        <p>{*detail}</p>
                                    </div>
                                })}
                            </div>
                        }
                    }).collect::<Vec<_>>()}
                </div>
            </div>

            <div class="about-section">
                <h2>"Detailed Pipeline"</h2>
                <Pipeline />
            </div>
        </div>
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_feature_under_its_heading_starts_with_a_capital() {
        assert_eq!(capitalised("pre-aggregates data"), "Pre-aggregates data");
        assert_eq!(capitalised("MERGE ... RETURNING"), "MERGE ... RETURNING");
    }
}
