"""HTTP API and CLI tests, including a real worker subprocess killed with SIGKILL."""
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from fastapi.testclient import TestClient

from dwf.api import create_app
from dwf.cli import main
from examples.ledger import Ledger
from examples.orders import registry

ROOT = Path(__file__).resolve().parents[1]


def test_api_start_status_history_signal(tmp_path, env):
    app = create_app(str(tmp_path / "api.db"), registry)
    with TestClient(app) as http:
        r = http.post("/workflows", json={"type": "approval", "input": {"order_id": "a", "amount": 1}, "id": "w1"})
        assert r.status_code == 201 and r.json() == {"id": "w1"}
        assert http.post("/workflows", json={"type": "nope"}).status_code == 400
        assert http.get("/workflows/w1").json()["status"] == "running"
        assert http.get("/workflows/missing").status_code == 404
        assert http.get("/workflows/missing/history").status_code == 404
        assert http.post("/workflows/w1/signals/approve", json={"ok": True}).status_code == 202
        assert http.post("/workflows/missing/signals/approve", json={}).status_code == 404
        kinds = [e["kind"] for e in http.get("/workflows/w1/history").json()]
        assert kinds == ["WorkflowStarted", "SignalReceived"]
        assert http.get("/stats").json() == {"running": 1}


def test_api_embedded_worker_completes_workflow(tmp_path, env):
    app = create_app(str(tmp_path / "api.db"), registry, embedded_worker=True)
    with TestClient(app) as http:
        http.post("/workflows", json={"type": "chain", "input": 3, "id": "c"})
        deadline = time.time() + 20
        while http.get("/workflows/c").json()["status"] == "running" and time.time() < deadline:
            time.sleep(0.02)
        row = http.get("/workflows/c").json()
        assert row["status"] == "completed" and row["result"] == 3
        # signalling a finished workflow is a conflict
        assert http.post("/workflows/c/signals/x", json=None).status_code == 409


def test_cli_start_status_history_signal(tmp_path, capsys):
    db = str(tmp_path / "cli.db")
    assert main(["--db", db, "start", "approval", '{"order_id": "x", "amount": 2}', "--id", "w"]) == 0
    assert capsys.readouterr().out.strip() == "w"
    assert main(["--db", db, "signal", "w", "approve", '{"ok": false}']) == 0
    main(["--db", db, "status", "w"])
    assert json.loads(capsys.readouterr().out)["status"] == "running"
    main(["--db", db, "history", "w"])
    assert "SignalReceived" in capsys.readouterr().out
    assert main(["--db", db, "status", "missing"]) == 1


def test_worker_process_survives_sigkill(tmp_path):
    db, ledger_path = str(tmp_path / "e.db"), str(tmp_path / "l.db")
    env = dict(os.environ, DWF_LEDGER=ledger_path, PYTHONPATH=str(ROOT))
    cmd = [sys.executable, "-m", "dwf", "--db", db, "worker", "--app", "examples.orders", "--decision-lease", "1"]
    for i in range(20):
        main(["--db", db, "start", "order",
              json.dumps({"order_id": f"o{i}", "qty": 1, "amount": 5, "delay": 0.3, "activity_timeout": 1.0}),
              "--id", f"w{i}"])
    p1 = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(0.6)
    p1.send_signal(signal.SIGKILL)
    p1.wait()
    p2 = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        from dwf import Store
        store = Store(db)
        deadline = time.time() + 60
        while store.count_by_status().get("running", 0) and time.time() < deadline:
            time.sleep(0.05)
        assert store.count_by_status() == {"completed": 20}
    finally:
        p2.kill()
        p2.wait()
    effects = Ledger(ledger_path).effects()
    assert len(effects) == 60  # 3 per order, no duplicates
