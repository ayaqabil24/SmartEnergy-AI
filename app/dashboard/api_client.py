"""Unique HTTP boundary between Streamlit and SmartEnergy AI FastAPI."""

import json
import os
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import streamlit as st


class BackendError(Exception):
    """Message adapté à l’interface, sans URL interne ni trace."""


def _request(base, timeout, path, params=(), payload=None):
    suffix = f"?{urlencode(params)}" if params else ""
    data = json.dumps(payload, allow_nan=False).encode() if payload is not None else None
    request = Request(f"{base}{path}{suffix}", data=data, headers={"Accept": "application/json"})
    if data is not None:
        request.add_header("Content-Type", "application/json")
    try:
        with urlopen(request, timeout=timeout) as response:
            return json.load(response)
    except HTTPError as exc:
        messages = {
            422: "Le backend a refusé les paramètres. Vérifiez les valeurs sélectionnées.",
            503: "Le backend ou ses données sont temporairement indisponibles. Réessayez dans un instant.",
        }
        raise BackendError(messages.get(exc.code, f"Le backend a renvoyé une erreur HTTP ({exc.code}).")) from None
    except (TimeoutError, URLError, ConnectionError):
        raise BackendError("Le backend ne répond pas. Réessayez après son démarrage.") from None
    except (ValueError, UnicodeError):
        raise BackendError("La réponse du backend est illisible.") from None


@st.cache_data(ttl=120, max_entries=64, show_spinner=False)
def _get_cached(base, timeout, path, params):
    return _request(base, timeout, path, params=params)


class ApiClient:
    def __init__(self):
        self.base = os.getenv("SMARTENERGY_API_URL", "http://127.0.0.1:8000").rstrip("/")
        self.timeout = float(os.getenv("SMARTENERGY_API_TIMEOUT_SECONDS", "8"))

    def ready(self):
        return _request(self.base, self.timeout, "/ready")

    def get(self, endpoint, *, live=False, **params):
        request = _request if live else _get_cached
        return request(self.base, self.timeout, f"/api/v1/{endpoint}", tuple(sorted(params.items())))

    def classify(self, fill_pct):
        return _request(self.base, self.timeout, "/api/v1/ml/classify", payload={"fill_pct": fill_pct})

    @staticmethod
    def refresh():
        _get_cached.clear()
