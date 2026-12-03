"""Accès aux données Open-Meteo : API réelle (avec nouvelles tentatives) ou instantané embarqué."""
import json
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
VARIABLES = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m"
TIMEOUT_SECONDS = 10
# Instantané de la couche brute (format identique à data/raw), utilisé sans réseau.
FIXTURE = Path("data/fixtures/historique.jsonl")


def session() -> requests.Session:
    retry = Retry(
        total=5,
        backoff_factor=1,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
    )
    s = requests.Session()
    s.mount("https://", HTTPAdapter(max_retries=retry))
    return s


def fetch(s: requests.Session, url: str, ville: dict, **params) -> dict:
    response = s.get(
        url,
        params={
            "latitude": ville["latitude"],
            "longitude": ville["longitude"],
            "timezone": "GMT",
            "wind_speed_unit": "kmh",
            **params,
        },
        timeout=TIMEOUT_SECONDS,
    )
    response.raise_for_status()
    return response.json()


def read_fixture() -> dict[int, dict]:
    with FIXTURE.open(encoding="utf-8") as f:
        lines = [json.loads(line) for line in f]
    return {line["ville_id"]: line["reponse"] for line in lines}
