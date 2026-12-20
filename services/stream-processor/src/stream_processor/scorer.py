"""Turns one live position into one ETA prediction (Connect JSON envelope for eta.predictions), or None.

A vessel is scored when it is under way, its AIS destination matches a known port, it is not yet
inside that port, and the model is loaded. One prediction per vessel per ``interval_s`` at most
(sooner when its destination changes), which keeps serving.eta_predictions_history small.
Features come from ml/features.py, so they match what the model was trained on.
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from ml import features as fx
from ml.model import GbtModel

from .context import Context

log = logging.getLogger("stream_processor.scorer")

TIMESTAMP = {"name": "org.apache.kafka.connect.data.Timestamp", "version": 1}
PREDICTION_SCHEMA = {
    "type": "struct",
    "name": "marley.eta.Prediction",
    "optional": False,
    "fields": [
        {"field": "mmsi", "type": "int64", "optional": False},
        {"field": "predicted_at", "type": "int64", "optional": False, **TIMESTAMP},
        {"field": "destination_port_id", "type": "string", "optional": True},
        {"field": "eta_predicted", "type": "int64", "optional": True, **TIMESTAMP},
        {"field": "minutes_remaining", "type": "double", "optional": True},
        {"field": "ais_eta", "type": "int64", "optional": True, **TIMESTAMP},
        {"field": "model_name", "type": "string", "optional": True},
        {"field": "model_version", "type": "string", "optional": True},
        {"field": "factors", "type": "string", "optional": True},
    ],
}
TOP_FACTORS = 5
TRACK_TTL_S = 2 * 3600  # forget a vessel not heard from for this long


class ModelFile:
    """The champion exported by ml/train.py; reloaded when the file changes (after retraining)."""

    def __init__(self, path: Path, check_s: float = 60) -> None:
        self.path, self.check_s = path, check_s
        self.model: GbtModel | None = None
        self._mtime = 0.0
        self._checked = -check_s

    def get(self, now: float) -> GbtModel | None:
        if now - self._checked >= self.check_s:
            self._checked = now
            try:
                mtime = os.path.getmtime(self.path)
            except OSError:
                if self.model is None:
                    log.warning("No model at %s yet: train one (marley_pipeline DAG); positions are skipped", self.path)
                return self.model
            if mtime != self._mtime:
                self.model, self._mtime = GbtModel.load(self.path), mtime
                log.info("Loaded model %s version %s", self.model.name, self.model.version)
        return self.model


class Scorer:
    def __init__(self, context: Context, model: ModelFile, interval_s: float = 180) -> None:
        self.context, self.model_file, self.interval_s = context, model, interval_s
        self.tracks: dict[int, fx.Track] = {}
        self.last_sent: dict[int, tuple[float, str]] = {}  # mmsi -> (wall time, port)
        self.heading: dict[str, dict[int, float]] = {}  # port -> {mmsi: wall time of last prediction}
        self._evicted_at = time.monotonic()

    def score(self, position: dict[str, Any], now_ms: int | None = None) -> dict[str, Any] | None:
        now_ms = now_ms or int(time.time() * 1000)
        self.context.refresh()
        self._evict(now_ms / 1000)
        model = self.model_file.get(time.monotonic())
        mmsi, ts_ms = int(position["mmsi"]), int(position["ts"])
        static = self.context.static.get(mmsi)
        port = self.context.port_for(static.destination) if static else None
        if static is None or port is None:
            self.tracks.pop(mmsi, None)
            return None

        lat, lon, sog, cog = position["lat"], position["lon"], position.get("sog"), position.get("cog")
        remaining = fx.haversine_nm(lat, lon, port.lat, port.lon)
        track = self.tracks.get(mmsi)
        if track is None or track.port_id != port.port_id:
            track = self.tracks[mmsi] = fx.Track(port.port_id)
        avg_sog, closing = track.add(ts_ms / 1000, sog, remaining)

        if model is None or not fx.is_under_way(sog, position.get("nav_status")) or remaining <= port.radius_nm:
            return None
        sent = self.last_sent.get(mmsi)
        if sent and sent[1] == port.port_id and now_ms / 1000 - sent[0] < self.interval_s:
            return None

        ts = datetime.fromtimestamp(ts_ms / 1000, UTC)
        values = {
            "remaining_nm": remaining, "dist_speed_min": fx.dist_speed_min(remaining, sog), "sog": sog,
            "avg_sog_1h": avg_sog, "closing_speed_1h": closing,
            "course_dev": fx.course_deviation(cog, fx.bearing_deg(lat, lon, port.lat, port.lon)),
            "fairway_nm": self.context.fairway_nm(lat, lon),
            "port_anchorages": self.context.port_anchorages.get(port.port_id),
            "vessel_type": fx.vessel_type_code(static.ship_type), "length": static.length, "draught": static.draught,
            **self.context.weather_near(lat, lon),
            "vessels_to_port": self._others_heading(port.port_id, mmsi, now_ms / 1000),
            "port_arrivals_7d": self.context.arrivals_7d.get(port.port_id, 0),
            "hour": ts.hour, "day_of_week": fx.day_of_week(ts), "month": ts.month,
        }  # fmt: skip
        x = fx.vector(values, model.features)
        _, predicted, contributions = model.explain(x)
        minutes = max(predicted - (now_ms - ts_ms) / 60_000, 0.0)  # from now, not from the position time
        top = sorted(range(len(x)), key=lambda i: -abs(contributions[i]))[:TOP_FACTORS]
        factors = {fx.LABELS.get(model.features[i], model.features[i]): round(contributions[i], 1) for i in top}

        self.last_sent[mmsi] = (now_ms / 1000, port.port_id)
        self.heading.setdefault(port.port_id, {})[mmsi] = now_ms / 1000
        if sent and sent[1] != port.port_id:
            self.heading.get(sent[1], {}).pop(mmsi, None)
        payload = {
            "mmsi": mmsi,
            "predicted_at": now_ms,
            "destination_port_id": port.port_id,
            "eta_predicted": now_ms + int(minutes * 60_000),
            "minutes_remaining": round(minutes, 1),
            "ais_eta": static.ais_eta_ms,
            "model_name": model.name,
            "model_version": model.version,
            "factors": json.dumps(factors),
        }
        return {"schema": PREDICTION_SCHEMA, "payload": payload}

    def _others_heading(self, port_id: str, mmsi: int, now_s: float) -> int:
        since = now_s - fx.TRAFFIC_WINDOW_MIN * 60
        return sum(1 for other, at in self.heading.get(port_id, {}).items() if other != mmsi and at >= since)

    def _evict(self, now_s: float) -> None:
        """Every 10 minutes, drop vessels not heard from in TRACK_TTL_S (bounded memory)."""
        if time.monotonic() - self._evicted_at < 600:
            return
        self._evicted_at = time.monotonic()
        stale = [m for m, t in self.tracks.items() if not t.points or t.points[-1][0] < now_s - TRACK_TTL_S]
        for mmsi in stale:
            self.tracks.pop(mmsi, None)
            self.last_sent.pop(mmsi, None)
        for vessels in self.heading.values():
            for mmsi in [m for m, at in vessels.items() if at < now_s - TRACK_TTL_S]:
                del vessels[mmsi]
