//! Explicit event parents and valid native JSON are preserved without leaking scope.
use servlet::telemetry;
pub(crate) fn exercise() {
    let first = servlet::info_span!("first");
    let second = servlet::info_span!(parent: None, "second");
    let _entered = first.enter();
    let before = telemetry::current_trace_context().unwrap();
    servlet::info!(message = "contextual", escaped = "quote \" and newline\n");
    servlet::info!(parent: &second, "explicit parent");
    assert_eq!(before, telemetry::current_trace_context().unwrap());
    servlet::info!(parent: None, "explicit root");
    servlet::info!("restored parent");
}
pub(crate) fn verify(logs: &str) {
    let events: Vec<serde_json::Value> = logs
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let find = |message| {
        events
            .iter()
            .find(|v| v["fields"]["message"] == message)
            .unwrap()
    };
    let contextual = find("contextual");
    let explicit = find("explicit parent");
    let root = find("explicit root");
    let restored = find("restored parent");
    assert_eq!(contextual["fields"]["escaped"], "quote \" and newline\n");
    assert!(contextual["trace_id"].as_str().is_some());
    assert_ne!(contextual["trace_id"], explicit["trace_id"]);
    assert_eq!(explicit["span"]["name"], "second");
    assert!(root.get("trace_id").is_none());
    assert_eq!(contextual["span_id"], restored["span_id"]);
}
