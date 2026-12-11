import json
from datetime import timedelta
from pathlib import Path

from pipeline.clean import clean_batch, parse_utc, records_from_hourly

FIXTURE = Path(__file__).parent.parent / "data" / "fixtures" / "historique.jsonl"

def test_fixture_covers_30_days_per_city_without_rejects():
    """Le mode simulation (correction sans réseau) doit fournir au moins 30 jours d'historique par ville."""
    lines = [json.loads(line) for line in FIXTURE.read_text(encoding="utf-8").splitlines()]
    assert sorted(line["ville_id"] for line in lines) == [1, 2, 3, 4, 5]
    for line in lines:
        records = records_from_hourly(line["ville_id"], line["reponse"])
        end = max(parse_utc(r["horodatage"]) for r in records)
        rows, rejects = clean_batch(records, after=None, until=end)
        assert rejects == []
        assert rows[-1]["horodatage"] - rows[0]["horodatage"] >= timedelta(days=30)