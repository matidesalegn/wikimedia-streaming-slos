"""wikistream <command>: every runnable piece of the project."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    for noisy in ("httpx", "httpx2"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(prog="wikistream")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("init", help="create topics, register schemas, create ClickHouse tables")
    p.add_argument("--no-clickhouse", action="store_true")

    p = sub.add_parser("ingest", help="read a source and produce to Kafka")
    p.add_argument("--source", choices=["live", "synthetic", "replay"], default="live")
    p.add_argument("--replay-file")
    p.add_argument("--max-events", type=int)

    p = sub.add_parser("capture", help="record the live stream to JSONL for --source replay")
    p.add_argument("--out", default="data/capture.jsonl")
    p.add_argument("--seconds", type=float, default=600)

    p = sub.add_parser("compat", help="check schema files against the registry (exit 1 if any break)")
    p.add_argument("files", nargs="*", help="default: schemas/*.avsc")
    p.add_argument("--subject", help="check every file against this subject")
    p.add_argument("--expect-incompatible", action="store_true",
                   help="invert: exit 1 unless every file is rejected (the CI demo of the gate)")
    p.add_argument("--register-baseline", metavar="DIR",
                   help="register the schemas in DIR first (CI: the base branch's schemas/)")

    sub.add_parser("slo-exporter", help="SLI probes, OpenTelemetry metrics and the alert webhook")

    p = sub.add_parser("scenario", help="acceptance scenario: duplicates, late, out-of-order, invalid")
    p.add_argument("--timeout", type=float, default=420)
    p.add_argument("--out", default="docs/results")

    p = sub.add_parser("drill", help="outage drill: stop the Flink task manager, follow the runbook")
    p.add_argument("--outage-seconds", type=float, default=240)
    p.add_argument("--mode", choices=["stop", "kill"], default="stop")
    p.add_argument("--out", default="docs/results")

    p = sub.add_parser("report", help="measured numbers from ClickHouse and Prometheus")
    p.add_argument("--minutes", type=int, default=30)
    p.add_argument("--out", default="docs/results")

    args = parser.parse_args(argv)

    if args.cmd == "init":
        from . import init

        print(json.dumps(init.run(clickhouse=not args.no_clickhouse), indent=2))
    elif args.cmd == "ingest":
        from . import ingest, telemetry

        telemetry.setup("wikistream-ingest")
        try:
            counts = ingest.run(args.source, replay_file=args.replay_file, max_events=args.max_events)
            print(json.dumps(counts))
        finally:
            telemetry.shutdown()
    elif args.cmd == "capture":
        from . import ingest

        print(ingest.capture(Path(args.out), args.seconds), "events")
    elif args.cmd == "compat":
        from . import compat

        return compat.main(args)
    elif args.cmd == "slo-exporter":
        from . import slo_exporter, telemetry

        telemetry.setup("wikistream-slo", trace_ratio=1.0)
        slo_exporter.serve()
    elif args.cmd == "scenario":
        from . import scenario, telemetry

        telemetry.setup("wikistream-scenario", trace_ratio=1.0)
        try:
            result = scenario.run(timeout_s=args.timeout)
        finally:
            telemetry.shutdown()
        text = json.dumps(result, indent=2, default=str)
        out = Path(args.out)
        out.mkdir(parents=True, exist_ok=True)
        (out / f"scenario_{result['minute']:%Y%m%dT%H%M}.json").write_text(text)
        print(text)
        return 0 if result["passed"] else 1
    elif args.cmd == "drill":
        from . import drill

        result = drill.run(outage_s=args.outage_seconds, out_dir=Path(args.out), mode=args.mode)
        print(json.dumps(result, indent=2, default=str))
        return 0 if result["passed"] else 1
    elif args.cmd == "report":
        from . import report

        print(json.dumps(report.run(minutes=args.minutes, out_dir=Path(args.out)), indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
