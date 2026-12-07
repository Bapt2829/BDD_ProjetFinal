from datetime import UTC, datetime

import pytest

from pipeline.clean import clean_batch, parse_utc, records_from_hourly, validate

VALID = {"ville_id": 1, "horodatage": "2026-12-01T10:00", "temperature": 5.2, "humidite": 80,
         "precipitation": 0.1, "vitesse_vent": 12}
UNITS = {"time": "iso8601", "temperature_2m": "°C", "relative_humidity_2m": "%", "precipitation": "mm",
         "wind_speed_10m": "km/h"}


def payload(times, temperatures, units=UNITS):
    n = len(times)
    return {"hourly_units": units, "hourly": {"time": times, "temperature_2m": temperatures,
            "relative_humidity_2m": [50] * n, "precipitation": [0.0] * n, "wind_speed_10m": [10] * n}}


def test_parse_utc_naive_is_utc_and_offsets_are_converted():
    assert parse_utc("2026-12-01T10:00") == datetime(2026, 12, 1, 10, tzinfo=UTC)
    assert parse_utc("2026-12-01T11:00+01:00") == datetime(2026, 12, 1, 10, tzinfo=UTC)


def test_validate_types_values():
    row, reason = validate({**VALID, "humidite": "80"})
    assert reason is None and row["humidite"] == 80.0 and row["horodatage"].tzinfo is UTC


@pytest.mark.parametrize("record, reason", [
    ({**VALID, "humidite": 150}, "valeur hors bornes : humidite=150.0"),
    ({**VALID, "temperature": None}, "valeur manquante : temperature"),
    ({**VALID, "vitesse_vent": "abc"}, "valeur non numérique : vitesse_vent"),
    ({**VALID, "precipitation": float("nan")}, "valeur hors bornes : precipitation=nan"),
    ({**VALID, "horodatage": "hier"}, "horodatage manquant ou invalide"),
    ({k: v for k, v in VALID.items() if k != "ville_id"}, "ville_id manquant ou invalide"),
    ({**VALID, "ville_id": 99999999999}, "ville_id manquant ou invalide"),
    ({**VALID, "ville_id": float("inf")}, "ville_id manquant ou invalide"),
    ({**VALID, "horodatage": "9999-12-31T23:59:59-01:00"}, "horodatage manquant ou invalide"),
    ([1, 2], "message qui n'est pas un objet JSON"),
])
def test_validate_rejects_with_reason(record, reason):
    assert validate(record) == (None, reason)


def test_clean_batch_dedup_incremental_and_rejects():
    records = records_from_hourly(1, payload(
        ["2026-12-01T00:00", "2026-12-01T01:00", "2026-12-01T01:00", "2026-12-01T02:00", "2026-12-01T03:00"],
        [1.0, 2.0, 2.0, None, 4.0],
    ))
    rows, rejects = clean_batch(records, after=parse_utc("2026-12-01T00:00"), until=parse_utc("2026-12-01T02:30"))
    assert [r["horodatage"].hour for r in rows] == [1]  # 00h déjà chargée, 01h dédoublonnée, 03h future
    assert [reason for _, reason in rejects] == ["valeur manquante : temperature"]


def test_unexpected_unit_fails_loudly():
    with pytest.raises(ValueError, match="Unité inattendue"):
        records_from_hourly(1, payload(["2026-12-01T00:00"], [1.0], units={**UNITS, "wind_speed_10m": "m/s"}))
