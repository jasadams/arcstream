//! The three engines Arcstream is built on: their cards, and the same features in the
//! diagram's click details.

pub struct Engine {
    pub name: &'static str,
    pub role: &'static str,
    pub pitch: &'static str,
    pub url: &'static str,
    /// A bold lead and the text after it.
    pub features: &'static [(&'static str, &'static str)],
}

pub const KASCADA: Engine = Engine {
    name: "Kascada",
    role: "Event streaming",
    pitch: "Speaks Kafka. Contains no Java.",
    url: "https://github.com/jasadams/kascada",
    features: &[
        ("Drop-in for Kafka clients", "existing producers and consumers connect unchanged"),
        ("Pure Rust", "no JVM and no C libraries"),
        ("One binary", "no ZooKeeper, no controller quorum, nothing else to run"),
    ],
};

pub const KORAL: Engine = Engine {
    name: "Koral",
    role: "Streaming SQL",
    pitch: "If you can write SQL, you can write a streaming job.",
    url: "https://github.com/jasadams/koral",
    features: &[
        ("100% SQL", "every transformation in Arcstream is a SQL file. No Java, no custom functions, no application code"),
        ("State in SQL", "MERGE ... RETURNING on state tables handles logic that usually needs custom code"),
        ("Time-aware results", "rolling 7, 30 and 90-day counts stay correct as days pass, even for users with no new events"),
        ("Vectorized", "runs on Apache DataFusion and Arrow"),
    ],
};

pub const FLAREDB: Engine = Engine {
    name: "FlareDB",
    role: "Real-time analytics",
    pitch: "A columnar database that has the answer ready before you ask.",
    url: "https://github.com/jasadams/flaredb",
    features: &[
        ("Star-tree indexes", "pre-aggregates data so group-bys skip the raw rows"),
        ("Columnar and vectorized", "Parquet storage, queried through Apache DataFusion and Arrow"),
        ("Real-time upserts", "streams straight from Kafka topics and keeps only the newest version of every profile"),
        ("Inverted, range and bloom indexes", "go straight to the rows that match"),
    ],
};

pub const ENGINES: [&Engine; 3] = [&KASCADA, &KORAL, &FLAREDB];
