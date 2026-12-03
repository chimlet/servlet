"""Save logs and reports for an integration run, with optional CI snapshots."""
import json
import os
from pathlib import Path


def save_evidence(work, logs, report, *, redactions):
    def sanitized(text):
        for value in redactions:
            text = text.replace(value, "[REDACTED]")
        return text

    artifact_root = os.environ.get("SERVLET_TEST_ARTIFACT_DIR")
    destination = None
    if artifact_root:
        destination = Path(artifact_root) / work.parent.name / work.name
        destination.mkdir(parents=True)

    # Each harness records the log files it writes. Copy sanitized contents into
    # separate files so a child that failed to stop cannot append to the artifact.
    for log in sorted(logs):
        if not log.is_file() or log.is_symlink():
            continue
        contents = sanitized(log.read_text(errors="replace"))
        log.write_text(contents)
        if destination:
            (destination / log.name).write_text(contents)

    results = sanitized(json.dumps(report, indent=2)) + "\n"
    (work / "results.json").write_text(results)
    if destination:
        (destination / "results.json").write_text(results)
