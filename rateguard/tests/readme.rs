// The examples of the README and the guide, so that they cannot go stale
// unnoticed: the getting-started one compiles as written, and runs on
// loopback.

use std::time::Duration;

use rateguard::{Decision, Guard, PartitionPolicy};

fn serve(_request: ()) {}
fn reject(_retry_after: Duration) {}

// As in the README, word for word between the markers; never run: the
// addresses are someone's fleet.
#[allow(dead_code)]
async fn getting_started() -> Result<(), rateguard::Error> {
    let request = ();
    // README: begin
    let guard = Guard::builder()
        .bind("0.0.0.0:7946")
        .advertise("10.0.0.3:7946")
        .seeds(["10.0.0.1:7946", "10.0.0.2:7946"])
        .limit(1_000)
        .burst(50)
        .partition_policy(PartitionPolicy::HoldDown(Duration::from_secs(30)))
        .insecure_gossip(true)
        .spawn()?;

    match guard.check("api:tenant-42") {
        Decision::Allow => serve(request),
        Decision::Deny { retry_after } => reject(retry_after),
    }
    // README: end
    Ok(())
}

// guide/security.md's, as above.
#[allow(dead_code)]
async fn signed_gossip() -> Result<(), Box<dyn std::error::Error>> {
    // README: begin
    use rateguard::{GossipAuth, Secret};

    let secret = Secret::new(std::fs::read("/etc/rateguard/gossip-secret")?)?;
    let guard = Guard::builder()
        .bind("0.0.0.0:7946")
        .advertise("10.0.0.3:7946")
        .seeds(["10.0.0.1:7946", "10.0.0.2:7946"])
        .limit(1_000)
        .gossip_auth(GossipAuth::Required, vec![secret])
        .key_salt(std::fs::read("/etc/rateguard/key-salt")?)
        .spawn()?;
    // README: end
    drop(guard);
    Ok(())
}

#[tokio::test]
async fn getting_started_runs_on_loopback() {
    let guard = Guard::builder()
        .bind("127.0.0.1:0")
        .limit(1_000)
        .burst(50)
        .partition_policy(PartitionPolicy::HoldDown(Duration::from_secs(30)))
        .insecure_gossip(true)
        .spawn()
        .unwrap();
    let allowed = (0..100)
        .filter(|_| guard.check("api:tenant-42").is_allowed())
        .count();
    assert_eq!(allowed, 25, "half of the burst of 50, the cold share");
}

// Every snippet between the markers, in the sources that compile and run
// it, must stand in the README or a page of the guide as it is there,
// indentation aside.
#[test]
fn the_readme_says_what_the_tested_examples_do() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    // A packaged crate has no workspace around it; nothing to compare.
    let Ok(mut readme) = std::fs::read_to_string(root.join("README.md")) else {
        return;
    };
    for page in std::fs::read_dir(root.join("guide")).unwrap() {
        readme += &std::fs::read_to_string(page.unwrap().path()).unwrap();
    }
    for source in [
        "rateguard/tests/readme.rs",
        "rateguard/examples/axum.rs",
        "rateguard-core/tests/readme.rs",
    ] {
        let text = std::fs::read_to_string(root.join(source)).unwrap();
        let mut rest = text.as_str();
        let mut found = 0;
        while let Some(at) = rest.find("// README: begin\n") {
            found += 1;
            let begin = at + "// README: begin\n".len();
            let end = begin + rest[begin..].find("// README: end").expect(source);
            check_snippet(&readme, source, &rest[begin..end]);
            rest = &rest[end..];
        }
        assert!(found > 0, "{source}: no README snippet");
    }
}

fn check_snippet(readme: &str, source: &str, body: &str) {
    // Up to the end of the last line: the marker's own indentation is
    // not part of the snippet.
    let body = &body[..body.rfind('\n').map_or(0, |i| i + 1)];
    let lines: Vec<&str> = body.lines().collect();
    let indent = lines
        .iter()
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.len() - line.trim_start().len())
        .min()
        .unwrap_or(0);
    let snippet: String = lines
        .iter()
        .map(|line| format!("{}\n", line.get(indent..).unwrap_or("")))
        .collect();
    assert!(
        readme.contains(&snippet),
        "{source}: neither the README nor the guide shows\n{snippet}"
    );
}
