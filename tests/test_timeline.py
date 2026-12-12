import json
from contextlib import closing
from uuid import uuid4

import pytest

from agentinfra.config import Settings
from agentinfra.execution.engine import submit
from agentinfra.storage.sqlite import SQLite
from agentinfra.timeline import read_timeline, render_timeline
from tests.test_durable import command, kill_at, run_worker


@pytest.mark.integration
def test_timeline_after_actual_worker_loss(tmp_path):
    with closing(SQLite(tmp_path)) as store:
        run_id, _ = submit(store, "unsafe", str(uuid4()), Settings())
        kill_at(tmp_path, "after_model_response", 0)
        assert run_worker(store) == run_id
        store.event(run_id, "message_acked", detail="example-secret-detail")
        result = command(tmp_path, "timeline", run_id, "--json")
        assert result["status"] == "SUCCEEDED"
        assert result["checkpoint"] == 12 and result["committed_effects"] == 1
        assert result["known_usage"] is None and result["repeated_model_reservations"] == 1
        assert result["ambiguous_attempts"] == 1
        assert len(result["workers"]) == 2
        assert len(result["failure_observed_at"]) == len(result["resumed_at"]) == 1
        assert "example-secret-detail" not in json.dumps(result)
        assert "takeover" in render_timeline(result)
        assert "worker=" in render_timeline(result)
        assert command(tmp_path, "timeline", str(uuid4()), expected=1)["reason"] == "unknown_run"


def test_repeated_reservations_are_unknown_when_event_scan_caps(tmp_path, monkeypatch):
    monkeypatch.setattr("agentinfra.timeline.PAGE_SIZE", 1)
    monkeypatch.setattr("agentinfra.timeline.MAX_PAGES", 1)
    with closing(SQLite(tmp_path)) as store:
        run_id, _ = submit(store, "safe", str(uuid4()), Settings())
        result = read_timeline(store, run_id)
    assert not result["event_scan_complete"]
    assert result["repeated_model_reservations"] is None
