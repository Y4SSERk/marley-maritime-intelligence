"""Retraining decision of the marley_pipeline DAG (ml group)."""

from monitoring.drift import decide


def test_first_model_is_trained() -> None:
    assert decide(0, None, None, model_registered=False).retrain


def test_force() -> None:
    assert decide(0, None, 10.0, model_registered=True, force=True).retrain


def test_too_few_predictions_do_not_trigger() -> None:
    decision = decide(10, 99.0, 10.0, model_registered=True, min_predictions=50)
    assert not decision.retrain and not decision.drift


def test_degraded_mae_triggers_retraining() -> None:
    decision = decide(200, 13.0, 10.0, model_registered=True, tolerance=0.2)
    assert decision.drift and decision.retrain


def test_mae_within_tolerance() -> None:
    decision = decide(200, 11.9, 10.0, model_registered=True, tolerance=0.2)
    assert not decision.drift and not decision.retrain


def test_no_reference_metric_is_not_drift() -> None:
    assert not decide(200, 30.0, None, model_registered=True).retrain
