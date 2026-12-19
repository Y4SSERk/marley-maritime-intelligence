"""Response and request models (the API contract used by the web app and the agent tools)."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class VesselPosition(BaseModel):
    mmsi: int
    ts: datetime
    lat: float
    lon: float
    sog: float | None = Field(None, description="Speed over ground, knots")
    cog: float | None = Field(None, description="Course over ground, degrees")
    heading: int | None = None
    nav_status: int | None = None
    received_at: datetime


class VesselSummary(VesselPosition):
    """One vessel on the live map: position, identity, AIS ETA and predicted ETA."""

    name: str | None = None
    ship_type: int | None = None
    destination: str | None = None
    ais_eta: datetime | None = Field(None, description="Crew-reported ETA from AIS")
    eta_predicted: datetime | None = Field(None, description="MARLEY predicted ETA")
    minutes_remaining: float | None = None
    destination_port_id: str | None = None
    predicted_at: datetime | None = Field(None, description="When the predicted ETA was computed")


class VesselStatic(BaseModel):
    imo: int | None = None
    call_sign: str | None = None
    name: str | None = None
    ship_type: int | None = None
    length: float | None = None
    beam: float | None = None
    draught: float | None = None
    destination: str | None = None
    ais_eta: datetime | None = None
    updated_at: datetime


class EtaPrediction(BaseModel):
    mmsi: int
    predicted_at: datetime
    destination_port_id: str | None = None
    eta_predicted: datetime | None = None
    minutes_remaining: float | None = None
    ais_eta: datetime | None = None
    ais_eta_minus_predicted_min: float | None = Field(
        None, description="Positive: the crew ETA is later than MARLEY's prediction"
    )
    model_name: str | None = None
    model_version: str | None = None
    factors: dict[str, Any] | None = Field(None, description="Main drivers of the prediction (FR-11)")


class VesselMatch(BaseModel):
    mmsi: int
    name: str | None = None
    ship_type: int | None = None
    destination: str | None = None
    last_seen: datetime | None = None


class VesselDetail(BaseModel):
    mmsi: int
    position: VesselPosition | None = None
    static: VesselStatic | None = None
    prediction: EtaPrediction | None = None


class TrackPoint(BaseModel):
    ts: datetime
    lat: float
    lon: float
    sog: float | None = None
    cog: float | None = None


class Port(BaseModel):
    port_id: str
    name: str
    lat: float
    lon: float
    radius_nm: float
    aliases: list[str]


class ExpectedArrival(BaseModel):
    mmsi: int
    name: str | None = None
    eta_predicted: datetime | None = None
    minutes_remaining: float | None = None
    ais_eta: datetime | None = None
    predicted_at: datetime


class PastArrival(BaseModel):
    mmsi: int
    name: str | None = None
    arrived_at: datetime


class PortArrivals(BaseModel):
    port: Port
    expected: list[ExpectedArrival]
    recent: list[PastArrival]


class WeatherObservation(BaseModel):
    element: str
    value: float | None = None
    unit: str | None = None
    observed_at: datetime


class StationWeather(BaseModel):
    station_id: str
    lat: float
    lon: float
    distance_km: float | None = Field(None, description="Distance to the query point or route")
    observations: list[WeatherObservation]


class RouteWeather(BaseModel):
    mmsi: int
    destination_port_id: str
    stations: list[StationWeather]
    note: str


class ChatRequest(BaseModel):
    message: str = Field(..., min_length=1, max_length=2000)
    conversation_id: str | None = None


class ChatResponse(BaseModel):
    answer: str
    conversation_id: str
    sources: list[str] = Field(default_factory=list, description="Data the answer is based on")


class TrafficDensity(BaseModel):
    hours: int
    cell_lat_deg: float
    cell_lon_deg: float
    max_vessels: int
    cells: list[tuple[float, float, int]] = Field(description="[lon, lat, distinct vessels] per grid cell centre")
