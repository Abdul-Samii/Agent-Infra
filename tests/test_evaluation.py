import hashlib
import json

import pytest

from experiments.analyze import distribution, matches_report, summarize
from experiments.evaluate import manifest


def test_frozen_local_matrix_and_balanced_matched_groups():
    frozen = manifest(42, controls=10, repeats=5)
    assert frozen == manifest(42, controls=10, repeats=5)
    assert len(frozen["trials"]) == 125
    for name in ("stateless", "checkpoint", "full"):
        rows = [row for row in frozen["trials"] if row["baseline"] == name and not row["effect"]]
        assert len(rows) == 40
        assert sum(row["fault"] is None for row in rows) == 10
    assert sum(row["effect"] for row in frozen["trials"]) == 5


def test_report_evidence_and_nearest_rank():
    report = json.dumps(
        {
            "fixture": "unsafe",
            "findings": [
                {"rule_id": "SSH_OPEN_WORLD", "severity": "high", "evidence": "main.tf.json"},
                {
                    "rule_id": "S3_PUBLIC_ACCESS_BLOCK_DISABLED",
                    "severity": "high",
                    "evidence": "main.tf.json",
                },
            ],
        }
    )
    sha = hashlib.sha256(report.encode()).hexdigest()
    assert matches_report(report, "unsafe", sha) == (True, 0, 0)
    assert matches_report(report, "safe", sha) == (False, 2, 0)
    assert matches_report(report, "unsafe", "bad") == (False, 0, 2)
    assert distribution([4, 1, 5, 2, 3]) == {"n": 5, "median": 3, "p95": 5, "min": 1, "max": 5}


def test_verifier_rejects_missing_trials(tmp_path):
    (tmp_path / "manifest.json").write_text(json.dumps({"trials": [{"trial_id": "missing"}]}))
    (tmp_path / "trials.jsonl").touch()
    (tmp_path / "events.jsonl").touch()
    with pytest.raises(ValueError, match="frozen schedule"):
        summarize(tmp_path)
