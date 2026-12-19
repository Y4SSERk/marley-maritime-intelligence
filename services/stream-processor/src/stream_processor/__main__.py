"""Entry point: python -m stream_processor

Quix Streams app (FR-06): ais.positions -> score with the champion ETA model -> eta.predictions,
which Kafka Connect sinks to serving.eta_predictions (latest) and serving.eta_predictions_history.

Offsets are committed by the consumer group, so after a restart scoring resumes where it stopped
(at-least-once; a replayed prediction is an idempotent upsert). Per-vessel rolling state is in
memory and rebuilds within an hour of positions.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

from psycopg.conninfo import make_conninfo
from quixstreams import Application

from .context import Context
from .scorer import ModelFile, Scorer


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    conninfo = make_conninfo(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT") or 5432),
        dbname=os.getenv("POSTGRES_DB") or "marley",
        user=os.getenv("POSTGRES_USER") or "marley",
        password=os.getenv("POSTGRES_PASSWORD", ""),
        application_name="marley-stream-processor",
    )
    scorer = Scorer(
        Context(conninfo),
        ModelFile(Path(os.getenv("MODEL_PATH") or "/models/marley-eta.json")),
        interval_s=float(os.getenv("ETA_PREDICTION_INTERVAL_S") or 180),
    )

    app = Application(
        broker_address=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        consumer_group="marley-eta-scorer",
        auto_offset_reset="latest",  # first start: score live traffic, not a day of backlog
        use_changelog_topics=False,  # no Quix state store: nothing to restore
        state_dir="/tmp/quix-state",  # writable by the non-root user, unused
        loglevel="INFO",
    )
    positions = app.topic("ais.positions", key_deserializer="str", value_deserializer="json")
    predictions = app.topic("eta.predictions", key_serializer="str", value_serializer="json")

    sdf = app.dataframe(positions)
    sdf = sdf.apply(lambda value: scorer.score(value.get("payload", value))).filter(lambda value: value is not None)
    sdf.to_topic(predictions)
    app.run()


if __name__ == "__main__":
    main()
