
"""Unregularized multinomial LR reference adaptation."""

import numpy as np

from scipy.optimize import minimize
from scipy.special import logsumexp


def fit_paper_lr(X, y, intercept=False):

    X = np.asarray(X, dtype=np.float64)
    y = np.asarray(y, dtype=np.int64)

    assert X.ndim == 2 and X.shape[1] == 2
    assert len(X) == len(y)
    assert np.isfinite(X).all()
    assert np.isin(y, [0, 1, 2]).all()

    counts = np.bincount(y, minlength=3)

    assert np.count_nonzero(counts) >= 2

    # Sample standard deviation.
    # Constant features receive zero coefficients.

    scale = X.std(axis=0, ddof=1)

    active = scale > 0

    inverse_scale = np.divide(
        1.0,
        scale,
        out=np.zeros_like(scale),
        where=active
    )

    # Do not center features when no intercept is fitted.

    mean = (
        X.mean(axis=0)
        if intercept
        else np.zeros(X.shape[1])
    )

    Z = (X - mean) * inverse_scale

    if intercept:

        Z = np.column_stack([
            Z,
            np.ones(len(X))
        ])

    n, p = Z.shape

    initial = np.zeros((3, p))

    if intercept:

        bias = np.log1p(counts)

        initial[:, -1] = bias - bias.mean()

    row_idx = np.arange(n)

    def objective(parameters):

        weights = parameters.reshape(3, p)

        scores = Z @ weights.T

        log_denominator = logsumexp(
            scores,
            axis=1
        )

        loss = np.mean(
            log_denominator
            - scores[row_idx, y]
        )

        residual = np.exp(
            scores - log_denominator[:, None]
        )

        residual[row_idx, y] -= 1

        gradient = (
            residual.T @ Z
        ) / n

        return float(loss), gradient.ravel()

    result = minimize(
        objective,
        initial.ravel(),
        jac=True,
        method="L-BFGS-B",
        options={
            "maxiter": 100,
            "maxcor": 10,
            "maxls": 50,
            "ftol": 1e-12,
            "gtol": 1e-6
        }
    )

    weights = result.x.reshape(3, p)

    finite = bool(
        np.isfinite(weights).all()
        and np.isfinite(result.fun)
    )

    return {
        "weights": weights.tolist(),
        "mean": mean.tolist(),
        "inverse_scale": inverse_scale.tolist(),
        "fit_intercept": bool(intercept),
        "finite": finite,
        "optimizer_success": bool(result.success),
        "optimizer_status": int(result.status),
        "optimizer_message": str(result.message),
        "iterations": int(result.nit),
        "objective": (
            float(result.fun)
            if np.isfinite(result.fun)
            else None
        )
    }


def predict_paper_lr(X, model):

    assert model["finite"]

    X = np.asarray(X, dtype=np.float64)

    Z = (
        X - np.asarray(model["mean"])
    ) * np.asarray(model["inverse_scale"])

    if model["fit_intercept"]:

        Z = np.column_stack([
            Z,
            np.ones(len(X))
        ])

    scores = Z @ np.asarray(
        model["weights"]
    ).T

    assert np.isfinite(scores).all()

    # np.argmax selects the first label at an exact tie.
    # Native prediction behavior is checked separately.

    return np.argmax(scores, axis=1)


def model_log_loss(X, y, model):

    X = np.asarray(X, dtype=np.float64)
    y = np.asarray(y, dtype=np.int64)

    Z = (
        X - np.asarray(model["mean"])
    ) * np.asarray(model["inverse_scale"])

    if model["fit_intercept"]:

        Z = np.column_stack([
            Z,
            np.ones(len(X))
        ])

    scores = Z @ np.asarray(
        model["weights"]
    ).T

    return float(np.mean(
        logsumexp(scores, axis=1)
        - scores[np.arange(len(y)), y]
    ))
