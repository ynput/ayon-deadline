"""Deadline server info cache when webservice is not available."""

from __future__ import annotations

import pytest
import requests

from ayon_deadline import addon
from ayon_deadline.lib import DeadlineConnectionInfo, DeadlineWebserviceError


@pytest.mark.parametrize(
    "error",
    [
        requests.exceptions.ConnectionError("refused"),
        requests.exceptions.ReadTimeout("no response"),
    ],
)
def test_failed_connection_is_cached(monkeypatch, error):
    urls = []

    def get(url, **kwargs):
        urls.append(url)
        raise error

    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr(addon._ServerInfoCache, "_items", {})
    con_info = DeadlineConnectionInfo(
        "default", "http://deadline:8081", None, None
    )

    for _ in range(2):
        with pytest.raises(DeadlineWebserviceError):
            addon._ServerInfoCache.get(con_info)

    # One query per endpoint, the second call uses cached failure
    assert len(urls) == 4
