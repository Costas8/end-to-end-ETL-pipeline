from __future__ import annotations

import json
from dataclasses import dataclass
from typing import List, Literal

from pydantic import BaseModel, Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict


class CityConfig(BaseModel):
    city: str = Field(min_length=1)
    latitude: float
    longitude: float


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    ENV: str = "dev"
    LOG_LEVEL: str = "INFO"

    POSTGRES_HOST: str
    POSTGRES_PORT: int = 5432
    POSTGRES_DB: str
    POSTGRES_USER: str
    POSTGRES_PASSWORD: str
    DATABASE_URL: str | None = None

    ETL_MODE: Literal["incremental", "backfill"] = "incremental"
    BACKFILL_PAST_DAYS: int = 14
    FORECAST_DAYS: int = 2
    WRITE_RAW_JSON: bool = True
    WRITE_STAGING_PARQUET: bool = True

    OPEN_METEO_BASE_URL: str = "https://api.open-meteo.com/v1/forecast"
    OPEN_METEO_TIMEOUT_SECONDS: int = 20
    OPEN_METEO_MAX_RETRIES: int = 4
    OPEN_METEO_BACKOFF_SECONDS: float = 1.2
    OPEN_METEO_HOURLY_FIELDS: str = (
        "temperature_2m,apparent_temperature,relative_humidity_2m,precipitation,"
        "wind_speed_10m,surface_pressure,cloud_cover,weather_code"
    )

    CITIES_JSON: str

    @property
    def database_url(self) -> str:
        if self.DATABASE_URL:
            return self.DATABASE_URL
        return (
            f"postgresql+psycopg://{self.POSTGRES_USER}:{self.POSTGRES_PASSWORD}"
            f"@{self.POSTGRES_HOST}:{self.POSTGRES_PORT}/{self.POSTGRES_DB}"
        )

    @property
    def hourly_fields(self) -> List[str]:
        fields = [f.strip() for f in self.OPEN_METEO_HOURLY_FIELDS.split(",") if f.strip()]
        if not fields:
            raise ValueError("OPEN_METEO_HOURLY_FIELDS cannot be empty.")
        return fields

    @property
    def cities(self) -> List[CityConfig]:
        try:
            payload = json.loads(self.CITIES_JSON)
            if not isinstance(payload, list):
                raise ValueError("CITIES_JSON must be a JSON list.")
            return [CityConfig(**item) for item in payload]
        except (json.JSONDecodeError, TypeError, ValueError, ValidationError) as e:
            raise ValueError(
                "Invalid CITIES_JSON. Expected JSON like: "
                '[{"city":"New York","latitude":40.7,"longitude":-74.0}, ...]'
            ) from e


@dataclass(frozen=True)
class RuntimeContext:
    run_id: str
    env: str


def get_settings() -> Settings:
    return Settings()
