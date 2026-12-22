"""Schema Registry: register the contract, set compatibility, and check candidates.

The registry is the gate: producers run with auto-registration off, so a schema reaches
the topic only after `register` (run by `init` from schemas/ on the main branch). `check`
asks the registry whether a candidate is compatible with the latest registered version
under the subject's rule (BACKWARD here: consumers on the new schema can read every old
record), and exits non-zero when it is not, which is what fails CI on a breaking change.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

import httpx

CONTENT_TYPE = "application/vnd.schemaregistry.v1+json"


@dataclass
class CompatResult:
    subject: str
    candidate: str
    compatible: bool
    messages: list[str]


class Registry:
    def __init__(self, url: str, timeout: float = 10.0) -> None:
        self.url = url.rstrip("/")
        self.http = httpx.Client(timeout=timeout, headers={"Content-Type": CONTENT_TYPE})

    def wait_ready(self, attempts: int = 60) -> None:
        import time

        for _ in range(attempts):
            try:
                if self.http.get(f"{self.url}/subjects").status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(2)
        raise RuntimeError(f"schema registry not reachable at {self.url}")

    def set_compatibility(self, subject: str, level: str) -> None:
        r = self.http.put(f"{self.url}/config/{subject}", json={"compatibility": level})
        r.raise_for_status()

    def compatibility(self, subject: str) -> str | None:
        r = self.http.get(f"{self.url}/config/{subject}", params={"defaultToGlobal": "true"})
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json().get("compatibilityLevel")

    def register(self, subject: str, schema: str) -> int:
        r = self.http.post(f"{self.url}/subjects/{subject}/versions", json={"schema": schema})
        if r.status_code == 409:
            raise IncompatibleSchemaError(subject, r.json().get("message", r.text))
        r.raise_for_status()
        return int(r.json()["id"])

    def latest(self, subject: str) -> dict | None:
        r = self.http.get(f"{self.url}/subjects/{subject}/versions/latest")
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()

    def check(self, subject: str, schema: str, candidate: str = "") -> CompatResult:
        if self.latest(subject) is None:
            return CompatResult(subject, candidate, True, ["subject has no versions yet: nothing to break"])
        r = self.http.post(
            f"{self.url}/compatibility/subjects/{subject}/versions/latest",
            params={"verbose": "true"},
            json={"schema": schema},
        )
        r.raise_for_status()
        body = r.json()
        return CompatResult(subject, candidate, bool(body.get("is_compatible")), list(body.get("messages") or []))

    def delete_subject(self, subject: str) -> None:
        for permanent in ("false", "true"):
            r = self.http.delete(f"{self.url}/subjects/{subject}", params={"permanent": permanent})
            if r.status_code not in (200, 404):
                r.raise_for_status()


class IncompatibleSchemaError(RuntimeError):
    def __init__(self, subject: str, message: str) -> None:
        super().__init__(f"{subject}: {message}")
        self.subject = subject


def load_schema(path: Path) -> str:
    """Read and normalise an .avsc file (validates it is JSON and parses as Avro)."""
    import fastavro

    parsed = json.loads(path.read_text())
    fastavro.parse_schema(parsed)
    return json.dumps(parsed, separators=(",", ":"))


def subject_for(path: Path) -> str:
    """schemas/<subject>.avsc -> <subject> (TopicNameStrategy: '<topic>-value')."""
    return path.name.removesuffix(".avsc")
