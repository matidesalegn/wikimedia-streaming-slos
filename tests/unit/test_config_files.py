"""Static checks across the SQL, compose and alert files, so a renamed variable or rule
breaks a unit test instead of a running stack."""

import re

import yaml

from wikistream import db, slo


def test_flink_sql_placeholders_are_all_supplied(root):
    sql = (root / "flink/sql/windows.sql").read_text()
    used = set(re.findall(r"\$\{([A-Z_]+)\}", sql))
    script = (root / "docker/flink/submit-job.sh").read_text()
    supplied = set(re.search(r"for var in ([A-Z_ \\\n]+); do", script).group(1).replace("\\", " ").split())
    assert used <= supplied
    compose = yaml.safe_load((root / "docker-compose.yml").read_text())
    env = compose["services"]["flink-job"]["environment"]
    assert supplied <= set(env)


def test_watermark_bound_is_shorter_than_the_injected_late_delay(root):
    compose = yaml.safe_load((root / "docker-compose.yml").read_text())
    bound = int(compose["services"]["flink-job"]["environment"]["WATERMARK_DELAY_S"])
    assert 25 < bound < 45  # out_of_order (5-25 s) must stay on time, late (45-180 s) must not


def test_clickhouse_ddl_renders_and_splits(root):
    sql = (root / "clickhouse/init/01_tables.sql").read_text()
    rendered = db.render(sql, {"KAFKA_BOOTSTRAP": "kafka:9092", "SCHEMA_REGISTRY_URL": "http://sr:8081"})
    statements = db.statements(rendered)
    assert len(statements) == 18
    assert all("${" not in s for s in statements)


def test_alert_rules_use_recorded_ratios_and_the_documented_burn_rates(root):
    recorded = set()
    for path in (root / "prometheus/rules").glob("slo-recording.yml"):
        for group in yaml.safe_load(path.read_text())["groups"]:
            recorded |= {r["record"] for r in group["rules"]}
    for profile, windows in (("demo", slo.DEMO), ("production", slo.PRODUCTION)):
        rules = yaml.safe_load((root / f"prometheus/rules/slo-alerts-{profile}.yml").read_text())
        exprs = [r["expr"] for g in rules["groups"] for r in g["rules"]]
        for expr in exprs:
            for name in re.findall(r"slo:[a-z]+:error_ratio_rate\w+", expr):
                assert name in recorded, name
        for w in windows:
            assert any(f"rate{w.long_window} > ({w.burn_rate:g} *" in e for e in exprs), (profile, w)


def test_alertmanager_routes_to_the_webhook(root):
    am = yaml.safe_load((root / "alertmanager/alertmanager.yml").read_text())
    assert am["receivers"][0]["webhook_configs"][0]["url"].endswith("/alerts")


def test_late_split_is_deterministic_and_complementary(root):
    """Both branches must classify from one expression that depends only on the record and
    the watermark (no clock), with exactly complementary predicates, so a replayed event
    always takes the same single path (docs/decisions.md, section 7)."""
    sql = (root / "flink/sql/windows.sql").read_text()
    body = "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--"))
    assert "CURRENT_TIMESTAMP" not in body and "LOCALTIMESTAMP" not in body and "NOW()" not in body.upper()
    assert body.count("AS late_bound") == 1
    assert "ingested_at - INTERVAL" in body
    assert "WHERE event_time > late_bound" in body
    assert "WHERE event_time <= late_bound" in body


def test_nothing_is_happening_alerts_survive_a_missing_series(root):
    """`sum(...) == 0` is empty, not true, once the series are gone, and the alert resolves."""
    rules = yaml.safe_load((root / "prometheus/rules/pipeline.yml").read_text())["groups"][0]["rules"]
    for rule in rules:
        if "sum(" in rule["expr"] and rule["expr"].endswith("== 0"):
            assert "or vector(0)" in rule["expr"], rule["alert"]
    assert {"IngestStalled", "SloProbesMissing"} <= {r["alert"] for r in rules}


def test_every_alert_links_to_a_runbook_section(root):
    heads = {line[3:].strip().lower().replace(" ", "-")
             for line in (root / "docs/runbook.md").read_text().splitlines() if line.startswith("## ")}
    for path in (root / "prometheus/rules").glob("*.yml"):
        for group in yaml.safe_load(path.read_text())["groups"]:
            for rule in group["rules"]:
                if "alert" in rule:
                    page, _, anchor = rule["annotations"]["runbook"].partition("#")
                    assert (root / page).exists() and anchor in heads, rule["alert"]


def test_reset_also_forgets_the_stream_position(root):
    compose = yaml.safe_load((root / "docker-compose.yml").read_text())
    saved = compose["services"]["ingest"]["environment"]["INGEST_CURSOR_FILE"]
    makefile = (root / "Makefile").read_text()
    assert f"rm -f {saved.lstrip('/')}" in makefile.split("reset:")[1]
