"""Train, evaluate and register the ETA model (FR-05). Run by the marley_pipeline DAG (ml group), or by hand:

  docker compose exec airflow python -m ml.train

  1. rebuild gold.eta_features from Silver (ml/dataset.py, quality gate included)
  2. time-based split by voyage: the newest TEST_FRACTION of arrivals is the test set
  3. Spark MLlib GBTRegressor on the train set, predicting the ratio actual time / (distance / speed),
     so ETAs scale with distance beyond the longest training voyage (ml/model.py, RATIO_TARGET)
  4. MAE / RMSE in minutes on the test set, against the distance / speed and AIS ETA baselines,
     by distance band and weather (ml/evaluate.py)
  5. MLflow: parameters, Delta versions of the data, metrics (test_mae_min is the drift reference),
     evaluation report, feature importance; the model is registered as MLFLOW_MODEL_NAME
  6. only if it beats the baselines: alias MLFLOW_MODEL_ALIAS (champion) and export to MODEL_EXPORT_PATH,
     the file the stream processor scores live (checked to predict exactly what Spark predicts)

Exit codes: 0 trained (champion or not), 1 not enough data, 2 quality gate failed.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressionModel, GBTRegressor
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ingestion.common.settings import Settings
from ingestion.common.spark import get_spark, read_delta
from quality.gates import exit_on_gate_failure

from . import dataset, evaluate
from . import features as fx
from .model import RATIO_BASE, RATIO_TARGET, GbtModel

log = logging.getLogger("ml.train")

ROOT = Path(__file__).resolve().parents[1]
MODEL_NAME = os.getenv("MLFLOW_MODEL_NAME", "marley-eta")
MODEL_ALIAS = os.getenv("MLFLOW_MODEL_ALIAS", "champion")
REFERENCE_METRIC = os.getenv("MLFLOW_REFERENCE_METRIC", "test_mae_min")
EXPERIMENT = os.getenv("MLFLOW_EXPERIMENT", "marley-eta")
EXPORT_PATH = Path(os.getenv("MODEL_EXPORT_PATH") or ROOT / "data/models/marley-eta.json")

TEST_FRACTION = 0.2
MIN_VOYAGES = 20
MIN_TEST_ROWS = 100
RATIO_RANGE = (0.2, 5.0)  # labels outside are clipped: stops and drifting at the end of a trip, not speed
PARAMS = {"maxDepth": 6, "maxIter": 80, "stepSize": 0.1, "subsamplingRate": 0.8, "maxBins": 64, "seed": 42}


def delta_version(spark: SparkSession, path: str) -> int | None:
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        return None
    return DeltaTable.forPath(spark, path).history(1).select("version").first()[0]


def prepare(df: DataFrame) -> DataFrame:
    filled = df.na.fill(fx.MISSING, [f for f in fx.FEATURES if f != "closing_speed_1h"]).na.fill(
        fx.MISSING_CLOSING, ["closing_speed_1h"]
    )
    lo, hi = RATIO_RANGE
    ratio = F.least(F.greatest(F.col("minutes_remaining") / F.col(RATIO_BASE), F.lit(lo)), F.lit(hi))
    labelled = filled.where(F.col(RATIO_BASE) > 0).withColumn("label", ratio)
    return VectorAssembler(inputCols=list(fx.FEATURES), outputCol="features").transform(labelled)


def to_minutes(scored: DataFrame) -> DataFrame:
    """Spark predicts the ratio; evaluation and the export check work in minutes."""
    return scored.withColumn("prediction", F.col("prediction") * F.col(RATIO_BASE))


def split(df: DataFrame) -> tuple[DataFrame, DataFrame, datetime]:
    """Train on older voyages, test on the newest: the cut is a quantile of the arrival time."""
    voyages = df.select("voyage_id", F.col("arrived_at").cast("double").alias("t")).distinct()
    cut = voyages.approxQuantile("t", [1 - TEST_FRACTION], 0.001)[0]
    cutoff = datetime.fromtimestamp(cut, UTC)
    is_test = F.col("arrived_at").cast("double") >= cut
    return df.where(~is_test), df.where(is_test), cutoff


def export_trees(model: GBTRegressionModel) -> list[dict[str, Any]]:
    """The trees of the Spark model as JSON (format in ml/model.py)."""
    return [
        {"weight": float(weight), "nodes": _flatten(tree._java_obj.rootNode())}
        for weight, tree in zip(model.treeWeights, model.trees, strict=True)
    ]


def _flatten(root: Any) -> list[list[float]]:
    """Depth-first node list: [feature, threshold, left, right, prediction]; leaves have feature -1."""
    nodes: list[list[float]] = []

    def walk(node: Any) -> int:
        index = len(nodes)
        nodes.append([])
        if node.getClass().getSimpleName() == "InternalNode":
            split = node.split()
            left, right = walk(node.leftChild()), walk(node.rightChild())
            nodes[index] = [split.featureIndex(), split.threshold(), left, right, node.prediction()]
        else:
            nodes[index] = [-1, 0.0, -1, -1, node.prediction()]
        return index

    walk(root)
    return nodes


def check_export(exported: GbtModel, scored: DataFrame, sample: int = 2000) -> float:
    """Largest gap between the JSON model and Spark on test rows; must be float noise."""
    rows = scored.select("features", "prediction").limit(sample).collect()
    worst = max((abs(exported.predict(r["features"].toArray()) - r["prediction"]) for r in rows), default=0.0)
    if worst > 1e-6 * max(1.0, max(abs(r["prediction"]) for r in rows)):
        raise RuntimeError(f"Exported model differs from Spark by {worst} minutes")
    return worst


def evaluation_rows(scored: DataFrame) -> list[evaluate.Row]:
    cols = ["minutes_remaining", "prediction", "dist_speed_min", "ais_eta_min", "remaining_nm", "weather_condition"]
    return [evaluate.Row(r[0], r[1], r[2], r[3], r[4], r[5]) for r in scored.select(*cols).toLocalIterator()]


def write_export(doc: dict[str, Any]) -> None:
    EXPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = EXPORT_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc), encoding="utf-8")
    tmp.replace(EXPORT_PATH)  # atomic: the stream processor never reads half a file
    log.info("Champion exported to %s", EXPORT_PATH)


def flat_metrics(report: dict[str, Any]) -> dict[str, float]:
    o = report["overall"]
    metrics = {
        REFERENCE_METRIC: o["mae_min"],
        "test_rmse_min": o["rmse_min"],
        "baseline_dist_speed_mae_min": o["dist_speed_mae_min"],
        "baseline_ais_eta_mae_min": o["ais_eta_mae_min"],
        "model_mae_on_ais_eta_rows_min": o["model_mae_on_ais_eta_rows_min"],
        "ais_eta_coverage": o["ais_eta_rows"] / o["rows"] if o["rows"] else 0.0,
    }
    for group in ("by_distance_band", "by_weather"):
        for label, scores in report[group].items():
            key = label.replace(" ", "").replace("+", "plus").replace("-", "_")
            metrics[f"mae_{key}"] = scores["mae_min"]
    return {k: float(v) for k, v in metrics.items() if v is not None}


def train(spark: SparkSession, settings: Settings) -> int:
    import mlflow
    from mlflow import MlflowClient

    from .pyfunc import EtaModel

    if not dataset.run(spark, settings):
        return 1
    path = settings.gold("eta_features")
    data = read_delta(spark, path)
    n_voyages = data.select("voyage_id").distinct().count()
    if n_voyages < MIN_VOYAGES:
        log.error(
            "Only %d voyages in gold.eta_features (need %d): load more HAIS history first", n_voyages, MIN_VOYAGES
        )
        return 1

    train_df, test_df, cutoff = split(prepare(data))
    train_df, test_df = train_df.persist(), test_df.persist()
    n_train, n_test = train_df.count(), test_df.count()
    if n_test < MIN_TEST_ROWS:
        log.error("Only %d test rows (need %d): load more HAIS history first", n_test, MIN_TEST_ROWS)
        train_df.unpersist()
        test_df.unpersist()
        return 1
    log.info("Training on %d rows, testing on %d rows (voyages arrived from %s)", n_train, n_test, cutoff)

    model = GBTRegressor(featuresCol="features", labelCol="label", **PARAMS).fit(train_df)
    scored = to_minutes(model.transform(test_df)).persist()
    report = evaluate.report(evaluation_rows(scored))
    doc = {"name": MODEL_NAME, "features": list(fx.FEATURES), "target": RATIO_TARGET, "trees": export_trees(model),
           "test_mae_min": report["overall"]["mae_min"]}  # fmt: skip
    gap = check_export(GbtModel(doc), scored)
    champion = evaluate.is_champion(report["beats_baselines"])
    importance = dict(zip(fx.FEATURES, (float(v) for v in model.featureImportances.toArray()), strict=True))
    log.info("Test MAE %.1f min; baselines: %s; champion: %s", report["overall"]["mae_min"],
             report["beats_baselines"], champion)  # fmt: skip

    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run(run_name=f"gbt-{datetime.now(UTC):%Y%m%d-%H%M}") as run:
        mlflow.log_params({**PARAMS, "features": ",".join(fx.FEATURES), "target": RATIO_TARGET, "train_rows": n_train, "test_rows": n_test,
                           "voyages": n_voyages, "test_from": cutoff.isoformat(), "test_fraction": TEST_FRACTION,
                           "eta_features_delta_version": delta_version(spark, path),
                           "silver_voyages_delta_version": delta_version(spark, settings.silver("voyages"))})  # fmt: skip
        mlflow.log_metrics({**flat_metrics(report), "export_max_gap_min": gap})
        mlflow.log_dict(report, "evaluation.json")
        mlflow.log_dict(dict(sorted(importance.items(), key=lambda kv: -kv[1])), "feature_importance.json")
        mlflow.set_tags({"beats_dist_speed": str(report["beats_baselines"]["dist_speed"]),
                         "beats_ais_eta": str(report["beats_baselines"]["ais_eta"]), "champion": str(champion)})  # fmt: skip
        with tempfile.TemporaryDirectory() as tmp:
            artifact = Path(tmp) / "model.json"
            artifact.write_text(json.dumps(doc), encoding="utf-8")
            mlflow.pyfunc.log_model(
                "model",
                python_model=EtaModel(),
                artifacts={"model": str(artifact)},
                code_paths=[str(ROOT / "ml"), str(ROOT / "pipelines/transform")],
                pip_requirements=["mlflow==2.17.2", "pandas"],
                registered_model_name=MODEL_NAME,
            )
        client = MlflowClient()
        version = max(client.search_model_versions(f"name = '{MODEL_NAME}' and run_id = '{run.info.run_id}'"),
                      key=lambda v: int(v.version)).version  # fmt: skip
        if champion:
            # Export first: if writing the file fails, the alias still names the model being served.
            write_export({**doc, "version": str(version), "run_id": run.info.run_id,
                          "trained_at": datetime.now(UTC).isoformat()})  # fmt: skip
            client.set_registered_model_alias(MODEL_NAME, MODEL_ALIAS, version)
            log.info("%s version %s is now @%s", MODEL_NAME, version, MODEL_ALIAS)
        else:
            log.warning("%s version %s does not beat the baselines: registered, not served", MODEL_NAME, version)
    scored.unpersist()
    train_df.unpersist()
    test_df.unpersist()
    return 0


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter).parse_args()
    settings = Settings.from_env()
    spark = get_spark("eta_training", settings)
    try:
        with exit_on_gate_failure():
            code = train(spark, settings)
    finally:
        spark.stop()
    sys.exit(code)


if __name__ == "__main__":
    main()
