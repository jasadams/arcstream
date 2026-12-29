# Design System — Arcstream

## Product Context
- **What this is:** A real-time Customer Data Platform reference architecture and live demo
- **Who it's for:** Engineers and architects evaluating CDP patterns, wanting to understand and implement their own
- **Space/industry:** Data infrastructure, streaming analytics, CDP
- **Project type:** Reference architecture showcase with live dashboard

## Memorable Thing
"This actually works — every piece is real, and you can understand the whole pipeline."

## Aesthetic Direction
- **Direction:** Industrial/Utilitarian — function-first, data-dense, monospace accents, muted palette
- **Decoration level:** Minimal — typography and data do the talking
- **Mood:** Serious engineering tool. Dark, quiet, precise. The architecture diagram with animated particles is the one moment of visual expression — everything else stays out of the way.

## Typography
- **Display/Hero:** Satoshi (700, 600) — geometric sans with personality, not generic
- **Body:** DM Sans (400, 500, 600) — clean and readable at small sizes, pairs well with Satoshi
- **UI/Labels:** DM Sans (500, 600) at 11-13px with letter-spacing for uppercase labels
- **Data/Tables:** Geist Mono (400, 500) with tabular-nums — aligned columns, honest numbers
- **Code:** Geist Mono
- **Loading:** Satoshi from Fontshare's CDN (`api.fontshare.com`; Bunny Fonts does not carry it). DM Sans and Geist Mono from Bunny Fonts CDN (`fonts.bunny.net`). No font files in this repository.
- **Scale:**
  - Hero: 28px / 700
  - Site title (header h1): 20px / 600
  - Page title: 20px / 600
  - Section heading: 18px / 600
  - Card title: 15px / 600
  - Body: 14px / 400
  - Small/labels: 13px / 500
  - Micro/badges: 11px / 600, uppercase, letter-spacing 0.5-1.5px

## Color
- **Approach:** Restrained — one warm accent, neutral grays, semantic colors only where meaningful
- **Primary accent:** `#D4944C` (warm amber) — used sparingly for active states, links, particle animations, accent borders
- **Accent hover:** `#E8A85E`
- **Accent dim:** `rgba(212, 148, 76, 0.12)` — backgrounds for badges, active time-range buttons
- **Background:** `#111115` (near-black with slight warmth)
- **Surface:** `#1c1c22` (cards, header, elevated elements)
- **Border:** `#2e2e38`
- **Text primary:** `#e8e8ec`
- **Text muted:** `#9898ae`
- **Semantic:**
  - Success/active: `#4ADE80` (green) — live indicators, active status dots, pipeline health
  - Warning/idle: `#F59E0B` (amber) — idle status, caution states
  - Error: `#EF4444` (red)
  - Green dim: `rgba(74, 222, 128, 0.12)` — backgrounds for live indicators
- **Dark mode:** This is dark-only. No light mode.
- **Chart palette** (8-slot, ordered for maximum hue separation on dark surfaces):
  1. `#D4944C` — amber (accent anchor)
  2. `#4A90D9` — cobalt
  3. `#9B6DD7` — amethyst
  4. `#36B5A0` — jade
  5. `#D96B8C` — raspberry
  6. `#E5C547` — saffron
  7. `#7E92A6` — steel
  8. `#46BA7E` — forest

## Spacing
- **Base unit:** 4px
- **Density:** Comfortable — data-dense where needed (tables, stats), breathing room elsewhere
- **Scale:** 2xs(2px) xs(4px) sm(8px) md(16px) lg(24px) xl(32px) 2xl(48px) 3xl(64px)
- **Container:** max-width 1200px, padding 24px

## Layout

### Approach
Grid-disciplined with narrative flow. The site guides visitors through a story: understand the system, then see it working live.

### Navigation
**Order:** Architecture | Profiles | Events | Analytics

Architecture first because that's why people visit. Renamed from Users/Stats to Profiles/Analytics for CDP-domain precision.

**Brand:** the product is "Arcstream" in the header, page titles ("Profiles — Arcstream") and social metadata.

**Footer (every page):** one muted, centred line, "Built with Kascada · Koral · FlareDB · Leptos", the three engines linking to their repositories.

**Header:** Minimal bar — product name left, nav links + GitHub icon right. 14px padding, surface background, border-bottom.

### Route Structure
| Route | Page | Purpose |
|-------|------|---------|
| `/` | Architecture | Front door — understand the system |
| `/profiles` | Profiles | Live user profile table |
| `/events` | Events | Real-time event stream |
| `/analytics` | Analytics | Charts and aggregations |
| `/profiles/:tenant/:id` | Profile Detail | Individual user timeline |

### Architecture Page (landing at `/`)
1. **Live pulse bar** — 3 metrics (events/sec, total profiles, total events) in a horizontal row, each with a pulsing green dot proving the pipeline is alive
2. **Hero block** — "REFERENCE ARCHITECTURE" badge, title, description, "Click any component to explore" hint
3. **Overview diagram** — interactive left-to-right SVG with particle animations (see Diagrams)
4. **Install CTA** — "Run it yourself" label, curl command in monospace, copy button. Full-width card.
5. **"See live data" link** — subtle prompt leading to Profiles page
6. **The engines** — three equal cards (stacked under 1000px) with an amber top border: name, role in Geist Mono amber, one-line pitch, three or four features (bold lead and short text), "View on GitHub". Directly under them the **proof strip**: three load-test figures styled like the pulse bar, without dots, and a small muted note. Promote only what sets an engine apart, never what every product of its kind does.
7. **The rest of the stack** — event producer, Query API and dashboard cards
8. **Design Decisions** — accordion/expandable list
9. **Detailed Pipeline** — last on the page, with the second diagram (see Diagrams)

The hero title says "Rust" once; after that only Kascada's "Pure Rust" feature does. Links to the engines' repositories are amber, visited or not.

The share image (`dashboard/public/og-image.png`, 1200×630) shows the badge, the hero title and the overview diagram in the site's fonts and colours; regenerate it when either changes.

### Diagrams
Both share one look: a full-width card with a dotted background, near-black boxes with grey borders, Satoshi labels with Geist Mono sublabels, grey pipes with an amber dashed flow and amber particles, and amber for the open item. Details open in a card with an amber top border directly below the diagram. Items are keyboard focusable; Enter or Space opens and closes.

- **Overview:** a straight left-to-right line of six boxes: Event Producer, Kascada, Koral (tall, listing its jobs), FlareDB, Query API and Dashboard. No other boxes, arrows or labels. Scrolls sideways inside its card on phones.
- **Detailed Pipeline:** the producer, every Kascada topic, every Koral job, FlareDB, the Query API and the dashboard. Left to right with long names broken at the hyphen; below 1000px the same diagram turned on its side.
  - The producer to unified-events, then FlareDB, the Query API and the dashboard, form one straight centre line. Sessions and profiles branch off unified-events, mirrored either side of it, and rejoin FlareDB from above and below (left and right on phones). Merges branches off identity-capture below the line (right on phones).
  - Connections run at right angles with rounded corners. Branches split from one shared point. No line crosses another or passes behind a box; the live-update lines run round the outside. The legend's last entry is "Live updates".
  - Topics are pills labelled "topic"; jobs are boxes labelled "job". The legend says which engine each belongs to. No colour coding.
  - A grey dashed link with particles is the Query API reading a topic itself for live updates.
  - Below 1000px details open as a bottom sheet (at most 70% of the screen height).
  - A job shows its views and INSERT; its table declarations are under "Table setup", closed at first. Long SQL scrolls inside its own box.
  - SQL colours, from the chart palette: keywords amber, types amethyst, functions cobalt, strings jade, numbers saffron, comments muted.
  - A topic shows a live sample of its records as a table with a header row, labelled with its rate (up to 1 record a second), with the Live/Paused toggle. Exactly 6 one-line rows of 28px, newest on top, at a fixed height with no scrolling; narrow screens (under 600px) keep the 3 or 4 most useful columns. UUIDs show their first 8 characters, long values end in an ellipsis, empty values are a muted dash. Geist Mono, tabular numbers.
  - A new record slides in at the top and the rest move down (350ms ease-out, transform only); the records already there on opening, resuming after a pause, and `prefers-reduced-motion` show no movement.
  - A close button returns focus to the item.

### Live/Paused Toggle (Profiles + Events pages)
- **Placement:** In the header row, next to the live indicator dot and page title
- **States:**
  - **Live (default):** Green pulsing dot + "Live" label in green. Data updates via WebSocket tick.
  - **Paused:** Orange static dot + "Paused" label in orange (`var(--orange)`, #F59E0B). WebSocket tick is gated — no data refetch until resumed.
- **Styling:** Clickable pill button. Background `var(--green-dim)` when live, `rgba(245, 158, 11, 0.12)` when paused. 11px/600/uppercase label. `cursor: pointer`. 150ms color/background transition.
- **Behavior:** Toggling to paused freezes the current table/stream in place. Toggling back to live immediately resumes updates (next tick refetches). Toggle state is per-page, not global — pausing profiles doesn't pause events.
- **Implementation:** A `paused: RwSignal<bool>` per page. The existing `Tick` context signal is only propagated to resources when `!paused.get()`. The toggle component reads and sets this signal.

### Profiles Page (`/profiles`)
- **Header row:** Page title ("User Profiles") with live/paused toggle on the left, compact inline stats (profiles count, events count, sessions count) on the right — all in one line
- **Data table** below with columns: status dot, name+avatar, last active, events, sessions, country, device
- **Pagination** at bottom

### Events Page (`/events`)
- Page title + live/paused toggle
- Real-time event stream below

### Analytics Page (`/analytics`)
- **Header row:** "Live Analytics" title with pulsing green live dot on the left, time range selector (24h, 7d, 30d, 90d) on the right — same line
- **Live callout:** Single-line accent-bordered status bar below the header. Left border 3px in `var(--accent)` (#D4944C), pulsing green dot, 13px DM Sans text, `var(--surface)` background. Content: "Every chart is answered live by FlareDB, from events that came through Kascada and Koral seconds ago." Reads as a status indicator, not documentation.
- **Metric cards row:** 5 cards in a horizontal row between the callout and charts. All values respond to the selected time range and animate with the odometer rolling-digit effect on change.
  - **Users** — unique active users in period (approximate distinct count of canonical_id)
  - **Sessions** — total sessions in period (COUNT from sessions table)
  - **Events** — total events processed in period (COUNT from events table)
  - **Avg Duration** — mean session length in seconds, formatted as "Xm Ys" (AVG of duration_sec)
  - **Events/Session** — engagement rate, computed server-side (events / sessions, 1 decimal)
- **Metric card styling:**
  - Label: 11px / 600wt / uppercase / letter-spacing 1px / `var(--text-muted)` — DM Sans
  - Value: 24px / 500wt / `var(--text)` — Geist Mono with `font-variant-numeric: tabular-nums`
  - Subtitle: 12px / 400wt / `var(--text-muted)` — shows period context (e.g. "last 7 days")
  - Card: `var(--surface)` background, `var(--shadow-card)`, 8px border-radius, 16px padding
  - Grid: `grid-template-columns: repeat(5, 1fr)`, gap 12px. At mobile (<768px): 2 columns, last card spans full width
  - Hover: subtle border-color shift to `var(--accent-dim)`
- **Odometer animation:** Reuse existing `RollingCounter` / `RollingDigit` components from `stats_bar.rs`. When time range changes, new values roll in digit-by-digit. Duration per digit: 400ms with ease-out easing, staggered 50ms per position for a cascade effect.
- **Data source:** New `analyticsSummary(range: TimeRange!)` GraphQL query in the Query API. Returns `{ users: u64, sessions: u64, events: u64, avgDurationSec: f64, eventsPerSession: f64 }`. All computed from FlareDB in a single `tokio::try_join!` of 4 queries (events/session derived server-side from events count / sessions count).
- **Chart grid:**
  - Events chart: full-width
  - Active Users + Sessions: 2-column pair
  - Avg Session Duration + Devices: 2-column pair
  - Top Pages: full-width horizontal bar chart
  - Browsers + Top Countries: 2-column pair

### Grid
- Single column at mobile (<768px)
- 2-column pairs at desktop for chart cards

### Border Radius
- Cards/containers: 8px
- Buttons/inputs: 6px
- Badges/pills: 100px (full round)
- Avatar: 50% (circle)
- Chart bars: 2px top corners

## Motion
- **Approach:** Minimal-functional with one expressive exception
- **Pipeline particles:** Animated SVG circles flowing along paths with glow filter — this is the signature visual element
- **Live pulse dots:** 2s ease-in-out infinite opacity+box-shadow animation on green status indicators
- **Transitions:** color/opacity changes at 150ms for hover states
- **Easing:** ease-out for enters, ease-in for exits, ease-in-out for continuous animations
- **No page transitions, no scroll animations, no loading skeletons** — the data appears instantly via SSR

## Shadows
- **Card shadow:** `0 1px 3px rgba(0,0,0,0.4), 0 0 0 1px var(--border)` — subtle depth + visible border
- **No elevation hierarchy** — flat design, borders define boundaries

## Decisions Log
| Date | Decision | Rationale |
|------|----------|-----------|
| 2026-05-26 | Architecture page as landing (/) | Visitors need to understand the system before data means anything |
| 2026-05-26 | Live pulse bar on architecture page | Proves the pipeline is alive — the "it actually works" moment |
| 2026-05-26 | Rename Users→Profiles, Stats→Analytics | CDP-domain terminology signals expertise |
| 2026-05-26 | Nav order: Architecture first | The architecture is why people visit; data pages are proof |
| 2026-05-26 | One-command install CTA on landing | Converts "interesting" into "I'll try it myself" |
| 2026-05-26 | Dark-only, no light mode | Data infrastructure tools are dark by convention; single mode reduces complexity |
| 2026-05-26 | Compact inline stats on Profiles page | Stats bar was taking vertical space without earning it; inline keeps density |
| 2026-05-26 | Time range selector in Analytics header row | Tighter hierarchy, less floating UI |
| 2026-05-27 | Live/Paused toggle on Profiles and Events pages | Users need to freeze data to explore without it shifting under their cursor |
| 2026-05-27 | Analytics page: 5 GA-style metric cards with odometer animation | Summary numbers at a glance before charts, emphasizes real-time nature |
| 2026-05-27 | Analytics blurb: accent-border callout with live dot | Status indicator treatment instead of documentation paragraph |
| 2026-05-27 | New analyticsSummary GraphQL query | Pre-aggregated totals per time range, not client-side timeseries summation |
| 2026-12-29 | A detailed pipeline below the overview shows every topic and job, with details on click | Visitors can follow an event through each step |
| 2026-12-29 | Satoshi from Fontshare | Bunny Fonts does not carry it |
| 2026-05-28 | "Deep Spectrum" chart palette | Old palette had 4 amber variants and 2 greens that bled together; new 8-slot palette maximizes hue separation with rich saturated tones |
