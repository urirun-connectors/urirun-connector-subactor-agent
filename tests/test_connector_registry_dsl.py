from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SPEC = ROOT / "urirun_connector_subactor_agent/connector.registry.policy"
MANIFEST = ROOT / "urirun_connector_subactor_agent/connector.manifest.json"
PROJECTION = ROOT / "urirun_connector_subactor_agent/generated/subactor-agent-routes.projection.json"
SIDECAR = ROOT / "urirun_connector_subactor_agent/generated/subactor-agent-routes.projection.json.meta.json"
TOON = ROOT / "urirun_connector_subactor_agent/generated/subactor-agent-routes.toon"


def _sha256(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def _find_registry_src() -> Path | None:
    for parent in ROOT.parents:
        candidate = parent / "wellmanifest" / "registry" / "src"
        if candidate.is_dir():
            return candidate
    return None


def test_connector_routes_projection_parity_effects_and_sidecar() -> None:
    assert PROJECTION.is_file()
    assert SIDECAR.is_file()
    assert TOON.is_file()

    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    proj = json.loads(PROJECTION.read_text(encoding="utf-8"))
    meta = json.loads(SIDECAR.read_text(encoding="utf-8"))

    expected_routes = sorted(manifest["routes"])
    by_uri = {entry["uri"]: entry for entry in proj["entries"]}
    assert sorted(by_uri) == expected_routes
    assert meta["entryCount"] == len(expected_routes)
    for uri, entry in by_uri.items():
        expected_effects = ["write"] if "/command/" in uri else ["read"]
        assert entry["effects"] == expected_effects

    assert meta["artifactSha256"] == _sha256(PROJECTION)
    assert meta["specSha256"] == _sha256(SPEC)
    assert meta["extraArtifacts"][0]["artifactSha256"] == _sha256(TOON)


def test_connector_policy_dsl_check_when_compiler_available() -> None:
    registry_src = _find_registry_src()
    if registry_src is None:
        return
    env = dict(os.environ)
    env["PYTHONPATH"] = str(registry_src)
    res = subprocess.run(
        [sys.executable, "-m", "wellmanifest_registry.cli", "check", str(SPEC), "--root", str(ROOT)],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "REGISTRY-CHECK-PASS" in res.stdout
