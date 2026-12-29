//! The pipeline drawn on the architecture page: its items, the links between them and
//! what each item's details say. Job SQL comes from `deploy/koral`, included at build time.

pub const IDENTITY_SQL: &str = include_str!("../../../../deploy/koral/identity.sql");
pub const UNIFIED_SQL: &str = include_str!("../../../../deploy/koral/unified.sql");
pub const MERGES_SQL: &str = include_str!("../../../../deploy/koral/merges.sql");
pub const SESSIONS_SQL: &str = include_str!("../../../../deploy/koral/sessions.sql");
pub const PROFILES_SQL: &str = include_str!("../../../../deploy/koral/profiles.sql");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Details {
    Topic {
        /// What one record is.
        record: &'static str,
    },
    Job {
        does: &'static str,
        remembers: &'static str,
        file: &'static str,
        sql: &'static str,
    },
    Service {
        does: &'static str,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct Item {
    pub id: &'static str,
    pub name: &'static str,
    pub tag: &'static str,
    /// Its step along the flow.
    pub col: u8,
    /// Across the flow: 0 is the centre line, -1 above it (left, top to bottom), 1 below.
    pub row: i8,
    /// The name as the narrow boxes of the left-to-right layout break it.
    pub lines: &'static [&'static str],
    pub details: Details,
}

#[derive(Clone, Copy, Debug)]
pub struct Link {
    pub from: &'static str,
    pub to: &'static str,
    /// The Query API reading a topic itself, for live updates.
    pub live: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    /// Left to right, for wide screens.
    Wide,
    /// The same diagram turned on its side, for phones.
    Tall,
}

/// Sizes in SVG units. "Along" is the direction data flows, "across" is at right angles.
struct Geometry {
    /// A box along and across the flow.
    along: f32,
    across: f32,
    /// Between steps, and the wider space where the flow splits.
    gap: f32,
    split_gap: f32,
    /// From the centre line to a branch.
    row: f32,
    /// From a branch out to the live-update lines.
    outside: f32,
}

const MARGIN: f32 = 8.0;
const CORNER: f32 = 9.0;

const fn geometry(layout: Layout) -> Geometry {
    match layout {
        Layout::Wide => Geometry { along: 80.0, across: 56.0, gap: 15.5, split_gap: 38.0, row: 88.0, outside: 28.0 },
        Layout::Tall => Geometry { along: 40.0, across: 108.0, gap: 16.0, split_gap: 34.0, row: 116.0, outside: 14.0 },
    }
}

impl Geometry {
    /// The centre of a step, along the flow. The flow splits after steps 3 and 5.
    fn step(&self, col: u8) -> f32 {
        let splits = [3, 5].into_iter().filter(|split| *split < col).count();
        MARGIN + self.along / 2.0
            + f32::from(col) * (self.along + self.gap)
            + splits as f32 * (self.split_gap - self.gap)
    }

    fn length(&self) -> f32 {
        self.step(10) + self.along / 2.0 + MARGIN
    }

    /// From the centre line to the live-update lines.
    fn edge(&self) -> f32 {
        self.row + self.across / 2.0 + self.outside
    }
}

impl Layout {
    /// A point given along and across the flow, as SVG coordinates.
    fn point(self, along: f32, across: f32) -> (f32, f32) {
        let across = across + geometry(self).edge() + MARGIN;
        match self {
            Layout::Wide => (along, across),
            Layout::Tall => (across, along),
        }
    }

    /// Width and height of the whole diagram.
    pub fn view_box(self) -> (f32, f32) {
        let g = geometry(self);
        let across = 2.0 * (g.edge() + MARGIN);
        match self {
            Layout::Wide => (g.length(), across),
            Layout::Tall => (across, g.length()),
        }
    }
}

/// An item's box.
#[derive(Clone, Copy, Debug)]
pub struct Rect {
    pub x: f32,
    pub y: f32,
    pub width: f32,
    pub height: f32,
}

pub fn rect(item: &Item, layout: Layout) -> Rect {
    let g = geometry(layout);
    let (x, y) = layout.point(g.step(item.col), f32::from(item.row) * g.row);
    let (width, height) = match layout {
        Layout::Wide => (g.along, g.across),
        Layout::Tall => (g.across, g.along),
    };
    Rect { x: x - width / 2.0, y: y - height / 2.0, width, height }
}

/// The corners of a connection, from one box's edge to the other's, in right angles.
pub fn route(connection: &Link, layout: Layout) -> Vec<(f32, f32)> {
    let g = geometry(layout);
    let (from, to) = (item(connection.from), item(connection.to));
    let (x1, x2) = (g.step(from.col), g.step(to.col));
    let (y1, y2) = (f32::from(from.row) * g.row, f32::from(to.row) * g.row);
    let (start, end) = (x1 + g.along / 2.0, x2 - g.along / 2.0);
    let corners = if connection.live {
        // Out to the side of the diagram, along it, and back in: unified-events over one
        // side, profile-updates the other.
        let side = if from.row == 0 { -1.0 } else { 1.0 };
        let out = side * g.edge();
        let half = side * g.across / 2.0;
        vec![(x1, y1 + half), (x1, out), (x2, out), (x2, half)]
    } else if from.row == to.row {
        vec![(start, y1), (end, y2)]
    } else if to.row != 0 {
        // Splitting off: every branch leaves from one point between the two steps.
        let split = (start + end) / 2.0;
        vec![(start, y1), (split, y1), (split, y2), (end, y2)]
    } else {
        // Rejoining: along the branch, then into the side of the box.
        vec![(start, y1), (x2, y1), (x2, f32::from(from.row) * g.across / 2.0)]
    };
    corners.into_iter().map(|(x, y)| layout.point(x, y)).collect()
}

/// An SVG path through `corners`, rounding each turn.
pub fn path(corners: &[(f32, f32)]) -> String {
    let towards = |from: (f32, f32), to: (f32, f32)| {
        let (dx, dy) = (to.0 - from.0, to.1 - from.1);
        let length = dx.abs() + dy.abs();
        (dx / length, dy / length)
    };
    let mut path = format!("M{:.1},{:.1}", corners[0].0, corners[0].1);
    for turn in corners.windows(3) {
        let (a, b, c) = (turn[0], turn[1], turn[2]);
        let (into, out) = (towards(a, b), towards(b, c));
        path += &format!(
            " L{:.1},{:.1} Q{:.1},{:.1} {:.1},{:.1}",
            b.0 - into.0 * CORNER, b.1 - into.1 * CORNER,
            b.0, b.1,
            b.0 + out.0 * CORNER, b.1 + out.1 * CORNER,
        );
    }
    let end = corners[corners.len() - 1];
    path + &format!(" L{:.1},{:.1}", end.0, end.1)
}

pub const ITEMS: [Item; 15] = [
    Item {
        id: "producer",
        name: "Event producer",
        tag: "simulated",
        col: 0,
        row: 0,
        lines: &["Event", "producer"],
        details: Details::Service {
            does: "A program that simulates visitors of several tenants: page views, clicks, \
                   signups, logins and feature use. Simulated users have habits that set how long \
                   their sessions last and whether they come back. It sends each event to \
                   raw-events, keyed by tenant. All data on this site is generated by it.",
        },
    },
    Item {
        id: "raw-events",
        name: "raw-events",
        tag: "Kascada topic",
        col: 1,
        row: 0,
        lines: &["raw-", "events"],
        details: Details::Topic {
            record: "One thing a visitor did, as the producer sent it. The visitor is not yet \
                     identified: the record has an anonymous ID and, once signed in, a user ID.",
        },
    },
    Item {
        id: "identity",
        name: "identity",
        tag: "Koral job",
        col: 2,
        row: 0,
        lines: &["identity"],
        details: Details::Job {
            does: "Works out who each event belongs to and adds that canonical ID to it. A new \
                   visitor gets a new ID, which the visitor keeps at first sign-in. A user ID \
                   seen before wins over the device's earlier ID, and the event records the old \
                   one so the two can be reported as merged.",
            remembers: "For each tenant, the canonical ID bound to every anonymous ID and to every \
                        user ID.",
            file: "deploy/koral/identity.sql",
            sql: IDENTITY_SQL,
        },
    },
    Item {
        id: "identity-capture",
        name: "identity-capture",
        tag: "Kascada topic",
        col: 3,
        row: 0,
        lines: &["identity-", "capture"],
        details: Details::Topic {
            record: "One raw event after identity resolution: it now carries the visitor's canonical \
                     ID and notes any merge it caused.",
        },
    },
    Item {
        id: "unified",
        name: "unified",
        tag: "Koral job",
        col: 4,
        row: 0,
        lines: &["unified"],
        details: Details::Job {
            does: "Publishes each identified event without the identity job's two merge columns. \
                   This is the event stream the rest of the pipeline reads.",
            remembers: "Nothing about earlier events, only its place in the input topic.",
            file: "deploy/koral/unified.sql",
            sql: UNIFIED_SQL,
        },
    },
    Item {
        id: "merges",
        name: "merges",
        tag: "Koral job",
        col: 4,
        row: 1,
        lines: &["merges"],
        details: Details::Job {
            does: "Picks out the events that joined two identities and writes one merge record \
                   for each.",
            remembers: "Nothing about earlier events, only its place in the input topic.",
            file: "deploy/koral/merges.sql",
            sql: MERGES_SQL,
        },
    },
    Item {
        id: "unified-events",
        name: "unified-events",
        tag: "Kascada topic",
        col: 5,
        row: 0,
        lines: &["unified-", "events"],
        details: Details::Topic {
            record: "One event with the canonical ID of the user who did it.",
        },
    },
    Item {
        id: "identity-merges",
        name: "identity-merges",
        tag: "Kascada topic",
        col: 5,
        row: 1,
        lines: &["identity-", "merges"],
        details: Details::Topic {
            record: "One merge: the canonical ID that was replaced and the one that replaced it. \
                     The pipeline ends here: no job or service uses it yet, so \
                     the old ID's earlier events, sessions and profile are not combined with the \
                     new one. The Query API only reads it to show you the records below.",
        },
    },
    Item {
        id: "sessions",
        name: "sessions",
        tag: "Koral job",
        col: 6,
        row: -1,
        lines: &["sessions"],
        details: Details::Job {
            does: "Groups events by tenant and session ID. A session closes after 30 minutes \
                   without an event, measured in event time, and the job then writes one summary \
                   of it. If no newer events arrive at all, event time stands still and the \
                   session stays open.",
            remembers: "What it has collected for every session still open, and how far event time \
                        has advanced (5 seconds behind the latest event).",
            file: "deploy/koral/sessions.sql",
            sql: SESSIONS_SQL,
        },
    },
    Item {
        id: "profiles",
        name: "profiles",
        tag: "Koral job",
        col: 6,
        row: 1,
        lines: &["profiles"],
        details: Details::Job {
            does: "Keeps one profile per tenant and canonical ID and publishes it again whenever \
                   any part changes: lifetime counts, events in the last 1, 7, 30 and 90 days, \
                   the latest page, country, device and browser, the top five pages and top three \
                   features, and the average length of closed sessions.",
            remembers: "Each user's running counts, page and feature counts, sessions, and the \
                        last published version of the profile.",
            file: "deploy/koral/profiles.sql",
            sql: PROFILES_SQL,
        },
    },
    Item {
        id: "session-events",
        name: "session-events",
        tag: "Kascada topic",
        col: 7,
        row: -1,
        lines: &["session-", "events"],
        details: Details::Topic {
            record: "The summary of one closed session.",
        },
    },
    Item {
        id: "profile-updates",
        name: "profile-updates",
        tag: "Kascada topic",
        col: 7,
        row: 1,
        lines: &["profile-", "updates"],
        details: Details::Topic {
            record: "The whole of one user's profile as it now stands, sent each time it is created or \
                     changes.",
        },
    },
    Item {
        id: "flaredb",
        name: "FlareDB",
        tag: "SQL analytics",
        col: 8,
        row: 0,
        lines: &["FlareDB"],
        details: Details::Service {
            does: "Loads three topics into three tables and answers SQL over them. events holds \
                   every record of unified-events; sessions holds the session summaries (without \
                   their page and event type lists); profiles holds the latest update for each \
                   tenant and canonical ID.",
        },
    },
    Item {
        id: "query-api",
        name: "Query API",
        tag: "GraphQL + WS",
        col: 9,
        row: 0,
        lines: &["Query API"],
        details: Details::Service {
            does: "A GraphQL service. It answers queries by running SQL on FlareDB. For live \
                   updates it reads unified-events and profile-updates itself and pushes new \
                   records to subscribed browsers over WebSockets. It also reads whichever \
                   topic is open on this page, to show a sample of its records.",
        },
    },
    Item {
        id: "dashboard",
        name: "Dashboard",
        tag: "Leptos",
        col: 10,
        row: 0,
        lines: &["Dashboard"],
        details: Details::Service {
            does: "The site you are reading, written with Leptos: rendered on the server, \
                   then made interactive with WebAssembly. It asks the Query API for data and \
                   subscribes to it for new events and profile changes.",
        },
    },
];

const fn link(from: &'static str, to: &'static str) -> Link {
    Link { from, to, live: false }
}

const fn live(from: &'static str, to: &'static str) -> Link {
    Link { from, to, live: true }
}

pub const LINKS: [Link; 18] = [
    link("producer", "raw-events"),
    link("raw-events", "identity"),
    link("identity", "identity-capture"),
    link("identity-capture", "unified"),
    link("identity-capture", "merges"),
    link("unified", "unified-events"),
    link("merges", "identity-merges"),
    link("unified-events", "sessions"),
    link("unified-events", "profiles"),
    link("sessions", "session-events"),
    link("profiles", "profile-updates"),
    link("unified-events", "flaredb"),
    link("session-events", "flaredb"),
    link("profile-updates", "flaredb"),
    link("flaredb", "query-api"),
    link("query-api", "dashboard"),
    live("unified-events", "query-api"),
    live("profile-updates", "query-api"),
];

/// The query API's name for a topic.
#[cfg(feature = "hydrate")]
pub fn topic_name(id: &str) -> String {
    id.to_ascii_uppercase().replace('-', "_")
}

/// The short label under an item's name in the detailed diagram.
pub fn label(item: &Item) -> &'static str {
    match item.details {
        Details::Topic { .. } => "topic",
        Details::Job { .. } => "job",
        Details::Service { .. } => item.tag,
    }
}

pub fn item(id: &str) -> &'static Item {
    ITEMS.iter().find(|item| item.id == id).expect("links name known items")
}

/// The items whose data `id` receives.
pub fn inputs(id: &str) -> impl Iterator<Item = &'static Item> + use<'_> {
    LINKS.iter().filter(move |link| link.to == id).map(|link| item(link.from))
}

/// The items `id` sends data to.
pub fn outputs(id: &str) -> impl Iterator<Item = &'static Item> + use<'_> {
    LINKS.iter().filter(move |link| link.from == id).map(|link| item(link.to))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOPICS: [&str; 6] = [
        "raw-events",
        "identity-capture",
        "unified-events",
        "identity-merges",
        "session-events",
        "profile-updates",
    ];
    const JOBS: [&str; 5] = ["identity", "unified", "merges", "sessions", "profiles"];

    fn ids(tag: &str) -> Vec<&'static str> {
        ITEMS.iter().filter(|i| i.tag == tag).map(|i| i.id).collect()
    }

    fn sorted<'a>(mut values: Vec<&'a str>) -> Vec<&'a str> {
        values.sort_unstable();
        values
    }

    #[test]
    fn the_diagram_has_the_ticket_items() {
        assert_eq!(sorted(ids("Kascada topic")), sorted(TOPICS.to_vec()));
        assert_eq!(sorted(ids("Koral job")), sorted(JOBS.to_vec()));
        let services: Vec<_> = ITEMS
            .iter()
            .filter(|i| matches!(i.details, Details::Service { .. }))
            .map(|i| i.id)
            .collect();
        assert_eq!(services, ["producer", "flaredb", "query-api", "dashboard"]);
        assert_eq!(ITEMS.len(), 15);
    }

    #[test]
    fn the_diagram_has_exactly_the_ticket_connections() {
        let got = sorted_pairs(LINKS.iter().map(|l| (l.from, l.to, l.live)).collect());
        let mut want = vec![
            ("producer", "raw-events"),
            ("raw-events", "identity"),
            ("identity", "identity-capture"),
            ("identity-capture", "unified"),
            ("unified", "unified-events"),
            ("identity-capture", "merges"),
            ("merges", "identity-merges"),
            ("unified-events", "sessions"),
            ("sessions", "session-events"),
            ("unified-events", "profiles"),
            ("profiles", "profile-updates"),
            ("unified-events", "flaredb"),
            ("session-events", "flaredb"),
            ("profile-updates", "flaredb"),
            ("flaredb", "query-api"),
            ("query-api", "dashboard"),
        ]
        .into_iter()
        .map(|(a, b)| (a, b, false))
        .collect::<Vec<_>>();
        want.push(("unified-events", "query-api", true));
        want.push(("profile-updates", "query-api", true));
        assert_eq!(got, sorted_pairs(want));
    }

    fn sorted_pairs<'a>(mut v: Vec<(&'a str, &'a str, bool)>) -> Vec<(&'a str, &'a str, bool)> {
        v.sort_unstable();
        v
    }

    #[test]
    fn job_links_match_the_tables_in_their_sql() {
        for job in ITEMS {
            let Details::Job { sql, .. } = job.details else { continue };
            let declared: Vec<&str> = sql
                .split("'topic' = '")
                .skip(1)
                .map(|rest| rest.split('\'').next().unwrap())
                .collect();
            let linked: Vec<&str> =
                inputs(job.id).chain(outputs(job.id)).map(|i| i.id).collect();
            assert_eq!(sorted(declared), sorted(linked), "{}", job.id);
        }
    }

    const LAYOUTS: [Layout; 2] = [Layout::Wide, Layout::Tall];

    type Segment = ((f32, f32), (f32, f32));

    fn segments(link: &Link, layout: Layout) -> Vec<Segment> {
        let corners = route(link, layout);
        corners.windows(2).map(|pair| (pair[0], pair[1])).collect()
    }

    /// The box around a segment; segments only run level or upright.
    fn bounds(((x1, y1), (x2, y2)): Segment) -> (f32, f32, f32, f32) {
        assert!(x1 == x2 || y1 == y2, "a connection runs at an angle");
        (x1.min(x2), y1.min(y2), x1.max(x2), y1.max(y2))
    }

    #[test]
    fn boxes_fit_and_do_not_overlap() {
        for layout in LAYOUTS {
            let (width, height) = layout.view_box();
            for (index, item) in ITEMS.iter().enumerate() {
                let a = rect(item, layout);
                assert!(a.x >= 0.0 && a.y >= 0.0, "{}", item.id);
                assert!(a.x + a.width <= width && a.y + a.height <= height, "{}", item.id);
                assert_eq!(item.lines.concat().replace(' ', ""), item.name.replace(' ', ""));
                for other in &ITEMS[index + 1..] {
                    let b = rect(other, layout);
                    let apart = a.x + a.width < b.x || b.x + b.width < a.x
                        || a.y + a.height < b.y || b.y + b.height < a.y;
                    assert!(apart, "{} {}", item.id, other.id);
                }
            }
        }
    }

    #[test]
    fn no_two_connections_cross() {
        for layout in LAYOUTS {
            for (index, one) in LINKS.iter().enumerate() {
                for other in &LINKS[index + 1..] {
                    // Connections from, or to, the same item may run together.
                    let joined = one.from == other.from || one.to == other.to
                        || one.to == other.from || one.from == other.to;
                    for a in segments(one, layout) {
                        for b in segments(other, layout) {
                            let (a, b) = (bounds(a), bounds(b));
                            let meet = a.0 <= b.2 && b.0 <= a.2 && a.1 <= b.3 && b.1 <= a.3;
                            // Each passing through the inside of the other.
                            let within = |low: f32, at: f32, high: f32| low < at && at < high;
                            let cross = (within(a.0, b.0, a.2) && within(b.1, a.1, b.3) && b.0 == b.2 && a.1 == a.3)
                                || (within(b.0, a.0, b.2) && within(a.1, b.1, a.3) && a.0 == a.2 && b.1 == b.3);
                            assert!(!cross && (joined || !meet),
                                "{layout:?}: {}->{} meets {}->{}", one.from, one.to, other.from, other.to);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn no_connection_passes_through_a_box() {
        for layout in LAYOUTS {
            for link in &LINKS {
                for segment in segments(link, layout) {
                    let (left, top, right, bottom) = bounds(segment);
                    for item in &ITEMS {
                        let b = rect(item, layout);
                        let inside = left < b.x + b.width - 0.01 && right > b.x + 0.01
                            && top < b.y + b.height - 0.01 && bottom > b.y + 0.01;
                        assert!(!inside, "{layout:?}: {}->{} through {}", link.from, link.to, item.id);
                    }
                }
            }
        }
    }

    #[test]
    fn the_sessions_and_profiles_branches_mirror_each_other() {
        let find = |from, to| LINKS.iter().find(|l| l.from == from && l.to == to && !l.live).unwrap();
        let pairs = [
            (find("unified-events", "sessions"), find("unified-events", "profiles")),
            (find("sessions", "session-events"), find("profiles", "profile-updates")),
            (find("session-events", "flaredb"), find("profile-updates", "flaredb")),
        ];
        for layout in LAYOUTS {
            let (width, height) = layout.view_box();
            let mirror = |(x, y): (f32, f32)| match layout {
                Layout::Wide => (x, height - y),
                Layout::Tall => (width - x, y),
            };
            for (above, below) in pairs {
                let mirrored: Vec<_> = route(above, layout).into_iter().map(mirror).collect();
                assert_eq!(mirrored, route(below, layout), "{layout:?} {}->{}", above.from, above.to);
            }
        }
    }

    #[test]
    fn turns_are_rounded() {
        assert_eq!(
            path(&[(0.0, 0.0), (20.0, 0.0), (20.0, 30.0)]),
            "M0.0,0.0 L11.0,0.0 Q20.0,0.0 20.0,9.0 L20.0,30.0"
        );
    }

    #[test]
    fn data_flows_forwards() {
        for link in LINKS {
            assert!(item(link.from).col < item(link.to).col, "{} -> {}", link.from, link.to);
        }
    }
}
