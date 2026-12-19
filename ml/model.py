"""The ETA model as exported by ml/train.py: the GBTRegressor's trees as JSON, scored in plain Python.

The stream processor loads this file instead of starting a JVM to run Spark MLlib (1 GB budget):
train.py checks on the test set that it predicts exactly what the Spark model predicts.

Prediction = sum over trees of weight x leaf value. Contributions (FR-11) follow the tree path
(Saabas): each split moves the running value from the node mean to the child mean, and that
change is credited to the split feature. base + sum(contributions) = prediction.

Target: with "target": "ratio_dist_speed" the trees predict actual time / (distance / speed), and the
ETA in minutes is that ratio times the dist_speed_min feature. A ratio carries over to distances the
training voyages did not reach, where trees predicting minutes directly would stay at the longest
trip they saw. Without "target" the trees predict minutes (models exported before this change).

Document format: {"name", "version", "features": [...], "target", "test_mae_min", "trees": [{"weight": w,
"nodes": [[feature, threshold, left, right, value], ...]}]}; a leaf has feature -1. Node 0 is the root.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

LEAF = -1
RATIO_TARGET = "ratio_dist_speed"
RATIO_BASE = "dist_speed_min"


class GbtModel:
    def __init__(self, doc: dict[str, Any]) -> None:
        self.doc = doc
        self.name: str = doc.get("name", "marley-eta")
        self.version: str = str(doc.get("version", ""))
        self.features: list[str] = list(doc["features"])
        self.trees: list[tuple[float, list[list[float]]]] = [(float(t["weight"]), t["nodes"]) for t in doc["trees"]]
        self.target: str = doc.get("target", "minutes")
        self._base = self.features.index(RATIO_BASE) if self.target == RATIO_TARGET else None

    def scale(self, x: Sequence[float]) -> float:
        """Minutes per unit of tree output: dist_speed_min for a ratio model, else 1."""
        return 1.0 if self._base is None else max(float(x[self._base]), 0.0)

    @classmethod
    def load(cls, path: str | Path) -> GbtModel:
        return cls(json.loads(Path(path).read_text(encoding="utf-8")))

    def predict(self, x: Sequence[float]) -> float:
        total = 0.0
        for weight, nodes in self.trees:
            node = nodes[0]
            while node[0] != LEAF:
                node = nodes[int(node[2] if x[int(node[0])] <= node[1] else node[3])]
            total += weight * node[4]
        return total * self.scale(x)

    def explain(self, x: Sequence[float]) -> tuple[float, float, list[float]]:
        """(base value, prediction, contribution of each feature) in minutes (scaled for a ratio model)."""
        base, contributions = 0.0, [0.0] * len(self.features)
        prediction = 0.0
        for weight, nodes in self.trees:
            node = nodes[0]
            base += weight * node[4]
            while node[0] != LEAF:
                feature = int(node[0])
                child = nodes[int(node[2] if x[feature] <= node[1] else node[3])]
                contributions[feature] += weight * (child[4] - node[4])
                node = child
            prediction += weight * node[4]
        k = self.scale(x)
        return base * k, prediction * k, [c * k for c in contributions]
