"""MARLEY ETA model (owner: ML workstream).

features.py  feature definitions shared by training (Spark) and live scoring (plain Python)
model.py     the exported GBT model: prediction and per-feature contributions, no Spark needed
evaluate.py  MAE / RMSE, baselines and breakdowns (plain Python)
dataset.py   Spark job: Silver -> gold.eta_features (labels, features, weather join)
train.py     Spark MLlib GBTRegressor, evaluation, MLflow registry, export for the stream processor
"""
