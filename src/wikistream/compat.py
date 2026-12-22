"""`wikistream compat`: the schema gate used by CI and `make compat`.

CI flow (see .github/workflows/ci.yml):
  1. start Kafka + Schema Registry,
  2. register the base branch's schemas (`--register-baseline base/schemas`): what is deployed,
  3. check the pull request's schemas against them: exit 1 on any incompatible change.
The `--expect-incompatible` mode inverts the result, so CI can also prove that the gate
rejects schemas/evolution/v3-breaking-rename.avsc.
"""

from __future__ import annotations

import logging
from pathlib import Path

from .config import SCHEMA_DIR, Settings
from .registry import Registry, load_schema, subject_for

log = logging.getLogger(__name__)


def main(args) -> int:
    settings = Settings()
    registry = Registry(settings.schema_registry_url)
    registry.wait_ready()

    if args.register_baseline:
        for path in sorted(Path(args.register_baseline).glob("*.avsc")):
            subject = subject_for(path)
            registry.set_compatibility(subject, "BACKWARD")
            schema_id = registry.register(subject, load_schema(path))
            print(f"baseline  {subject:<32} id={schema_id}  ({path})")

    files = [Path(f) for f in args.files] or sorted(SCHEMA_DIR.glob("*.avsc"))
    failures = 0
    for path in files:
        subject = args.subject or subject_for(path)
        result = registry.check(subject, load_schema(path), candidate=str(path))
        level = registry.compatibility(subject)
        verdict = "COMPATIBLE" if result.compatible else "BREAKING"
        print(f"{verdict:<10} {path} -> {subject} ({level})")
        for message in result.messages:
            if not message.startswith("{oldSchema:"):  # the whole old schema: too long to be useful
                print(f"           {message}")
        ok = (not result.compatible) if args.expect_incompatible else result.compatible
        failures += 0 if ok else 1

    if failures:
        what = "were accepted but should break" if args.expect_incompatible else "would break consumers"
        print(f"\n{failures} schema change(s) {what}.")
        return 1
    print("\nschema gate passed")
    return 0
