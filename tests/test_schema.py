import re
from pathlib import Path

from pipeline.clean import BOUNDS

SCHEMA = (Path(__file__).parent.parent / "sql" / "init.sql").read_text(encoding="utf-8")

def test_validation_bounds_match_sql_check_constraints():
    """Une mesure acceptée par le code ne doit jamais être refusée par un CHECK PostgreSQL (et inversement)."""
    between = {col: (float(low), float(high))
               for col, low, high in re.findall(r"CHECK \((\w+) BETWEEN (-?\d+) AND (-?\d+)\)", SCHEMA)}
    positive = set(re.findall(r"CHECK \((\w+) >= 0\)", SCHEMA))
    for column, (low, high) in BOUNDS.items():
        if column in positive:
            assert (low, high) == (0, float("inf")), column
        else:
            assert between[column] == (low, high), column
    assert set(BOUNDS) == positive | (set(between) - {"latitude", "longitude"})