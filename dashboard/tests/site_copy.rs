//! Nothing the site shows may name what the pipeline no longer runs on. Read from the
//! sources, so every page, detail and state is covered without rendering each one.

use std::path::Path;

const OLD: [&str; 8] = [
    "redpanda", "streamr", "flink", "pinot", "scylla", "rocksdb", "iceberg", "cdp dashboard",
];

fn check(path: &Path) {
    if path.is_dir() {
        for entry in std::fs::read_dir(path).expect("directory") {
            check(&entry.expect("entry").path());
        }
        return;
    }
    let text = std::fs::read_to_string(path).expect("text file").to_lowercase();
    for old in OLD {
        assert!(!text.contains(old), "{old} in {}", path.display());
    }
}

#[test]
fn nothing_shown_names_the_old_system() {
    let dashboard = Path::new(env!("CARGO_MANIFEST_DIR"));
    // The job SQL is shown on the page.
    for shown in ["src", "style", "index.html"] {
        check(&dashboard.join(shown));
    }
    let jobs = std::fs::read_dir(dashboard.join("../deploy/koral")).expect("job directory");
    for job in jobs.map(|entry| entry.expect("entry").path()) {
        if job.extension().is_some_and(|extension| extension == "sql") {
            check(&job);
        }
    }
}
