//! The clickable pipeline diagram and the details of the selected item.

mod model;
mod records;
mod sql;

use leptos::prelude::*;
#[cfg(feature = "hydrate")]
pub use records::TopicRecord;
use model::{Details, Item, Layout, ITEMS, LINKS};

const DEFS_SVG: &str = concat!(
    r#"<pattern id="arch-dots" width="24" height="24" patternUnits="userSpaceOnUse">"#,
    r#"<circle cx="12" cy="12" r="0.6" fill="rgba(255,255,255,0.04)"/>"#,
    r#"</pattern>"#,
    r#"<filter id="particle-glow" x="-200%" y="-200%" width="500%" height="500%">"#,
    r#"<feGaussianBlur in="SourceGraphic" stdDeviation="2" result="blur"/>"#,
    r#"<feMerge><feMergeNode in="blur"/><feMergeNode in="SourceGraphic"/></feMerge>"#,
    r#"</filter>"#,
);

/// The dot pattern and particle glow both diagrams draw with. It is rendered once: a
/// definition inside a hidden SVG does not paint.
#[component]
pub fn DiagramDefs() -> impl IntoView {
    view! {
        <svg width="0" height="0" class="diagram-defs" aria-hidden="true">
            <defs inner_html=DEFS_SVG />
        </svg>
    }
}

/// Dots travelling along each `(path, seconds, dots)`, in the direction of the path.
pub fn particles_svg<'a>(paths: impl IntoIterator<Item = (&'a str, f64, usize)>) -> String {
    let mut svg = String::with_capacity(4096);
    for (path, dur, count) in paths {
        for i in 0..count {
            let delay = -(dur * i as f64 / count as f64);
            let r = if i % 2 == 0 { 3 } else { 2 };
            let op = if i == 0 { "0.9" } else { "0.5" };
            svg.push_str(&format!(
                r##"<circle r="{r}" fill="#D4944C" filter="url(#particle-glow)">"##
            ));
            svg.push_str(&format!(
                r##"<animateMotion dur="{dur}s" repeatCount="indefinite" begin="{delay:.1}s" path="{path}"/>"##
            ));
            svg.push_str(&format!(
                r##"<animate attributeName="opacity" values="0;{op};{op};0" keyTimes="0;0.1;0.9;1" dur="{dur}s" repeatCount="indefinite" begin="{delay:.1}s"/>"##
            ));
            svg.push_str("</circle>");
        }
    }
    svg
}

fn prefix(layout: Layout) -> &'static str {
    match layout {
        Layout::Wide => "pl-wide",
        Layout::Tall => "pl-tall",
    }
}

#[component]
pub fn Pipeline() -> impl IntoView {
    let active = RwSignal::new(None::<&'static str>);
    // The box that opened the details, to give the keyboard back to on close.
    let opener = StoredValue::new(String::new());
    let toggle = move |id: &'static str, layout: Layout| {
        opener.set_value(format!("{}-{id}", prefix(layout)));
        active.update(|open| *open = if *open == Some(id) { None } else { Some(id) })
    };
    let close = move || {
        active.set(None);
        opener.with_value(|id| focus_element(id));
    };

    let diagram = move |layout: Layout| {
        let (width, height) = layout.view_box();
        let paths: Vec<(String, bool)> = LINKS
            .iter()
            .map(|link| (model::path(&model::route(link, layout)), link.live))
            .collect();
        let particles = particles_svg(
            paths.iter().map(|(path, live)| (path.as_str(), if *live { 3.5 } else { 1.8 }, 2)),
        );
        view! {
            <svg viewBox=format!("0 0 {width} {height}")
                 class=format!("pl-svg {}", prefix(layout))
                 role="group"
                 aria-label="Detailed pipeline diagram">
                <rect width=width height=height fill="url(#arch-dots)" />
                {paths.into_iter().map(|(path, live)| if live {
                    view! { <path d=path class="pipe-live" /> }.into_any()
                } else {
                    view! {
                        <path d=path.clone() class="pipe-base" />
                        <path d=path class="pipe-flow" />
                    }.into_any()
                }).collect_view()}
                <g inner_html=particles style="pointer-events:none" />
                {ITEMS.iter().map(|item| {
                    let id = item.id;
                    let open = move || active.get() == Some(id);
                    let model::Rect { x, y, width, height } = model::rect(item, layout);
                    let lines = match layout {
                        Layout::Wide => item.lines.to_vec(),
                        Layout::Tall => vec![item.name],
                    };
                    // Topics are pills; jobs and services are boxes.
                    let radius = if matches!(item.details, Details::Topic { .. }) { height / 2.0 } else { 5.0 };
                    let centre = x + width / 2.0;
                    // Lines of text 13 units apart, centred in the box.
                    let first = y + height / 2.0 - (lines.len() as f32 * 13.0 + 11.0) / 2.0 + 10.0;
                    let tag_y = first + lines.len() as f32 * 13.0 + 1.0;
                    view! {
                        <DiagramButton
                            id=format!("{}-{id}", prefix(layout))
                            kind="pl-node"
                            item=id
                            label=format!("{}, {}", item.name, item.tag)
                            controls="pl-detail"
                            open=Signal::derive(open)
                            on_toggle=Callback::new(move |()| toggle(id, layout))>
                            <rect x=x y=y width=width height=height rx=radius class="arch-rect" />
                            {lines.into_iter().zip(0u8..).map(|(line, n)| view! {
                                <text x=centre y=first + f32::from(n) * 13.0 class="arch-label">{line}</text>
                            }).collect_view()}
                            <text x=centre y=tag_y class="arch-sublabel">{model::label(item)}</text>
                        </DiagramButton>
                    }
                }).collect_view()}
            </svg>
        }
    };

    view! {
        <div class="about-diagram pl-card">
            <ul class="pl-legend">
                <li><span class="pl-key pl-key-topic"></span>"Kascada topic"</li>
                <li><span class="pl-key pl-key-job"></span>"Koral job"</li>
                <li><span class="pl-key pl-key-link"></span>"Data flow"</li>
                <li><span class="pl-key pl-key-live"></span>"Live updates"</li>
            </ul>
            {diagram(Layout::Wide)}
            {diagram(Layout::Tall)}
        </div>

        <div id="pl-detail">
            // Keyed, so another item's details start closed and scrolled to the top.
            <For
                each=move || active.get()
                key=|id| *id
                children=move |id| {
                    let item = model::item(id);
                    view! {
                        <div class="node-detail pl-detail">
                            <div class="node-detail-header">
                                <div>
                                    <div class="pl-kind">{item.tag}</div>
                                    <h3 class="node-detail-title">{item.name}</h3>
                                    <p class="node-detail-desc">{summary(item)}</p>
                                </div>
                                <button class="node-detail-close" aria-label="Close details" on:click=move |_| close()>
                                    "\u{2715}"
                                </button>
                            </div>
                            {details_view(item)}
                        </div>
                    }
                }
            />
        </div>
    }
}

/// A box in either diagram that opens and closes its details, by mouse or keyboard.
#[component]
pub fn DiagramButton(
    id: String,
    /// A class beside the shared `arch-node`.
    #[prop(optional)]
    kind: &'static str,
    /// The pipeline item the box stands for.
    #[prop(optional)]
    item: Option<&'static str>,
    label: String,
    /// The element the details appear in.
    controls: &'static str,
    open: Signal<bool>,
    on_toggle: Callback<()>,
    children: Children,
) -> impl IntoView {
    view! {
        <g id=id
           class=format!("arch-node {kind}")
           class:active=move || open.get()
           data-item=item
           role="button"
           tabindex="0"
           aria-label=label
           aria-expanded=move || open.get().to_string()
           aria-controls=controls
           on:click=move |_| on_toggle.run(())
           on:keydown=move |event| {
               let key = event.key();
               if key == "Enter" || key == " " {
                   event.prevent_default();
                   on_toggle.run(());
               }
           }>
            {children()}
        </g>
    }
}

/// What the item is, in a sentence or two.
fn summary(item: &Item) -> &'static str {
    match item.details {
        Details::Topic { record, .. } => record,
        Details::Job { does, .. } | Details::Service { does } => does,
    }
}

#[cfg_attr(not(feature = "hydrate"), allow(unused_variables))]
pub fn focus_element(id: &str) {
    #[cfg(feature = "hydrate")]
    {
        use wasm_bindgen::JsCast;
        let element = web_sys::window()
            .and_then(|w| w.document())
            .and_then(|d| d.get_element_by_id(id));
        if let Some(svg) = element.and_then(|e| e.dyn_into::<web_sys::SvgElement>().ok()) {
            let _ = svg.focus();
        }
    }
}

/// "a, b and c", or `none` when there is nothing to list.
fn names(items: impl Iterator<Item = &'static Item>, none: &str) -> String {
    let names: Vec<&str> = items.map(|i| i.name).collect();
    match names.split_last() {
        None => none.to_owned(),
        Some((last, [])) => (*last).to_owned(),
        Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
    }
}

fn fact(label: &'static str, value: String) -> impl IntoView {
    view! {
        <dt>{label}</dt>
        <dd>{value}</dd>
    }
}

fn sql_box(statements: &[&'static str]) -> impl IntoView {
    let coloured = statements
        .iter()
        .enumerate()
        .flat_map(|(index, statement)| {
            let gap = (index > 0).then_some((sql::Token::Plain, "\n\n"));
            gap.into_iter().chain(sql::tokens(statement))
        })
        .map(|(token, text)| match token.class() {
            Some(class) => view! { <span class=class>{text}</span> }.into_any(),
            None => text.into_any(),
        })
        .collect_view();
    view! { <pre class="pl-code pl-sql" tabindex="0"><code>{coloured}</code></pre> }
}

fn details_view(item: &'static Item) -> AnyView {
    let id = item.id;
    match item.details {
        Details::Topic { .. } => view! {
            <dl class="pl-facts">
                {fact("Written by", names(model::inputs(id), "Nothing"))}
                {fact("Read by", names(model::outputs(id), "No job or service yet"))}
            </dl>
            <records::Records topic=id />
        }
        .into_any(),
        Details::Job { remembers, file, sql, .. } => {
            let parts = sql::parts(sql);
            view! {
            <dl class="pl-facts">
                {fact("Reads", names(model::inputs(id), "Nothing"))}
                {fact("Writes", names(model::outputs(id), "Nothing"))}
                {fact("Remembers", remembers.to_owned())}
            </dl>
            <h4>"SQL " <span class="pl-file">{file}</span></h4>
            {sql_box(&parts.transformation)}
            <details class="pl-setup">
                <summary>"Table setup"</summary>
                {sql_box(&parts.setup)}
            </details>
            }
            .into_any()
        }
        Details::Service { .. } => view! {
            <dl class="pl-facts">
                {fact("Reads from", names(model::inputs(id), "Nothing; it generates the events"))}
                {fact("Sends to", names(model::outputs(id), "Your browser"))}
            </dl>
        }
        .into_any(),
    }
}
