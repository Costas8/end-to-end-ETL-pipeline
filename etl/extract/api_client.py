from __future__ import annotations

import logging
from datetime import date
from typing import Any, Dict, List, Optional

import requests
from requests import Response
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

LOGGER = logging.getLogger("etl.extract.api_client")


class OpenMeteoClient:
    def __init__(
        self,
        base_url: str,
        timeout_seconds: int = 20,
        max_retries: int = 4,
        backoff_seconds: float = 1.2,
        session: Optional[requests.Session] = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.session = session or requests.Session()

        LOGGER.info(
            "OpenMeteoClient configured base_url=%s timeout=%ss max_retries=%s backoff=%s",
            self.base_url,
            self.timeout_seconds,
            self.max_retries,
            self.backoff_seconds,
        )

    def _raise_for_status(self, resp: Response) -> None:
        try:
            resp.raise_for_status()
        except requests.HTTPError as e:
            snippet = (resp.text or "")[:500]
            raise requests.HTTPError(f"{str(e)} | response_snippet={snippet}") from e

    @retry(
        retry=retry_if_exception_type((requests.Timeout, requests.ConnectionError, requests.HTTPError)),
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=1.2, min=1, max=10),
        reraise=True,
    )
    def _get_with_retry(self, url: str, params: Dict[str, Any]) -> Dict[str, Any]:
        LOGGER.debug("GET %s params=%s", url, params)
        resp = self.session.get(url, params=params, timeout=self.timeout_seconds)
        self._raise_for_status(resp)
        return resp.json()

    def fetch_hourly_forecast(
        self,
        latitude: float,
        longitude: float,
        hourly_fields: List[str],
        timezone: str = "UTC",
        past_days: Optional[int] = None,
        forecast_days: int = 2,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> Dict[str, Any]:
        """
        If start_date/end_date provided, uses a bounded date range.
        Else uses past_days + forecast_days.
        """
        params: Dict[str, Any] = {
            "latitude": latitude,
            "longitude": longitude,
            "hourly": ",".join(hourly_fields),
            "timezone": timezone,
            "forecast_days": forecast_days,
        }

        if start_date and end_date:
            params["start_date"] = start_date.isoformat()
            params["end_date"] = end_date.isoformat()
        else:
            if past_days is None:
                past_days = 7
            params["past_days"] = int(past_days)

        payload = self._get_with_retry(self.base_url, params=params)

        if "hourly" not in payload or "time" not in payload.get("hourly", {}):
            raise ValueError(f"Unexpected Open-Meteo response shape: keys={list(payload.keys())}")

        return payload
