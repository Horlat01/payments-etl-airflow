"""Tests for the source simulator and the Bash extract step (no database needed)."""
import os
import shutil
import subprocess

import pandas as pd

from etl import simulate_source

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def test_simulator_is_deterministic_and_dirty():
    a, b = simulate_source.simulate("2026-11-01"), simulate_source.simulate("2026-11-01")
    pd.testing.assert_frame_equal(a, b)
    assert a.duplicated().sum() > 0                      # duplicates injected
    assert (a.CustomerRef == "").sum() > 0               # missing keys injected
    assert (a.AmountKobo < 0).sum() > 0                  # negative amounts injected
    assert (a.RiskScore >= 85).sum() > 0                 # high-risk rows for the fraud rules


def _env(tmp_path):
    data = tmp_path / "data"
    (data / "landing").mkdir(parents=True)
    shutil.copytree(os.path.join(ROOT, "data", "reference"), data / "reference")
    return dict(os.environ, DATA_DIR=str(data), LOG_DIR=str(tmp_path / "logs")), data


def _drop_file(env, data, ds):
    subprocess.run(["python3", "-m", "etl.simulate_source", "--ds", ds], cwd=ROOT, env=env, check=True,
                   capture_output=True)


def test_extract_happy_path_and_idempotent(tmp_path):
    env, data = _env(tmp_path)
    _drop_file(env, data, "2026-11-01")
    run = lambda: subprocess.run(["bash", "scripts/extract.sh", "2026-11-01"], cwd=ROOT, env=env,
                                 capture_output=True, text=True)
    assert run().returncode == 0
    assert (data / "raw" / "2026-11-01" / "gateway_txns_20261101.csv").exists()
    assert not (data / "landing" / "gateway_txns_20261101.csv").exists()
    second = run()
    assert second.returncode == 0 and "nothing to do" in second.stderr


def test_extract_rejects_corrupt_file(tmp_path):
    env, data = _env(tmp_path)
    _drop_file(env, data, "2026-11-01")
    with open(data / "landing" / "gateway_txns_20261101.csv", "a") as f:
        f.write("tampered\n")
    r = subprocess.run(["bash", "scripts/extract.sh", "2026-11-01"], cwd=ROOT, env=env,
                       capture_output=True, text=True)
    assert r.returncode == 1 and "checksum mismatch" in r.stderr


def test_extract_missing_file_exit_code_2(tmp_path):
    env, _ = _env(tmp_path)
    r = subprocess.run(["bash", "scripts/extract.sh", "2026-11-01"], cwd=ROOT, env=env,
                       capture_output=True, text=True)
    assert r.returncode == 2


def test_extract_rejects_bad_date(tmp_path):
    env, _ = _env(tmp_path)
    r = subprocess.run(["bash", "scripts/extract.sh", "2026-13-45"], cwd=ROOT, env=env,
                       capture_output=True, text=True)
    assert r.returncode == 1 and "Invalid" in r.stderr
