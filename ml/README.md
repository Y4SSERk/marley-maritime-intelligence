# ETA model — TODO

- **Model:** a GBTRegressor (Spark MLlib) trained on the Gold feature table.
- **Evaluation:** time-based split; MAE and RMSE in minutes, compared with the AIS ETA and distance ÷ speed baselines.
- **Registry:** register the model in MLflow (`http://mlflow:5000`, artifacts stored in `s3://mlflow`).
