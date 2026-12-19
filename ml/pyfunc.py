"""MLflow pyfunc wrapper of the exported model, so `mlflow.pyfunc.load_model("models:/marley-eta@champion")`
scores a DataFrame with one column per feature (names in ml/features.py, missing values allowed)."""

from __future__ import annotations

from typing import Any

import mlflow.pyfunc


class EtaModel(mlflow.pyfunc.PythonModel):
    def load_context(self, context: Any) -> None:
        from ml.model import GbtModel

        self.model = GbtModel.load(context.artifacts["model"])

    def predict(self, context: Any, model_input: Any, params: dict | None = None) -> list[float]:
        from ml.features import vector

        return [self.model.predict(vector(row, self.model.features)) for row in model_input.to_dict("records")]
