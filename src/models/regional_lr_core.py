
"""Candidate regional multinomial logistic regression.

Task 12d — experimental implementation.
Not yet approved for Task 11.
"""

import time
import numpy as np

from scipy.optimize import minimize
from scipy.special import logsumexp
from threadpoolctl import threadpool_limits


IMPLEMENTATION_VERSION = "0.1.1"

FEATURE_COLUMNS = (
    "pickup_latitude",
    "pickup_longitude"
)

ALLOWED_LABELS = (0, 1, 2)
ALLOWED_REG_PARAMS = (0.0, 0.001, 0.01)

UNKNOWN = -1
TIE = -2


# ==================================================
# 1. STANDARDIZATION
# ==================================================

def standardize_fit(X):

    X = np.asarray(X, dtype=np.float64)

    if X.ndim != 2 or X.shape[1] != 2:
        raise ValueError("Expected two input features")

    if len(X) < 2:
        raise ValueError("Insufficient fit records")

    if not np.isfinite(X).all():
        raise ValueError("Non-finite features")

    mean = X.mean(axis=0)

    # Sample standard deviation
    std = X.std(axis=0, ddof=1)

    # Detect constant features directly from their value range.
    # Avoid floating-point residuals in standard deviation.
    active = np.ptp(X, axis=0) > 0.0

    if np.any(active & ((std <= 0.0) | ~np.isfinite(std))):
        raise ValueError("Invalid feature standard deviation")

    scale = np.where(active, std, 1.0)

    Z = (X - mean) / scale

    # Constant features carry no information
    Z[:, ~active] = 0.0

    return Z, mean, scale, active


# ==================================================
# 2. MULTINOMIAL OBJECTIVE AND GRADIENT
# ==================================================

def objective_gradient(theta, Z, y, k, reg):

    n, d = Z.shape

    parameters = theta.reshape(k, d + 1)

    W = parameters[:, :d]
    b = parameters[:, d]

    logits = Z @ W.T + b

    log_normalizer = logsumexp(
        logits,
        axis=1,
        keepdims=True
    )

    log_probabilities = logits - log_normalizer

    loss = -np.mean(
        log_probabilities[np.arange(n), y]
    )

    penalty = 0.5 * reg * np.sum(W * W)

    objective = loss + penalty

    probabilities = np.exp(log_probabilities)

    probabilities[np.arange(n), y] -= 1.0

    grad_W = probabilities.T @ Z / n + reg * W

    grad_b = probabilities.mean(axis=0)

    gradient = np.column_stack(
        (grad_W, grad_b)
    ).ravel()

    return float(objective), gradient


# ==================================================
# 3. TRAIN REGIONAL MODEL
# ==================================================

def fit_regional_lr(X, labels, reg=0.0):

    started = time.perf_counter()

    X = np.asarray(X, dtype=np.float64)
    labels = np.asarray(labels)

    if labels.ndim != 1 or len(X) != len(labels):
        raise ValueError("Invalid labels or row alignment")

    if not np.isin(labels, ALLOWED_LABELS).all():
        raise ValueError("Unsupported service label")

    if reg not in ALLOWED_REG_PARAMS:
        raise ValueError("Unsupported regularization")

    classes, y, counts = np.unique(
        labels,
        return_inverse=True,
        return_counts=True
    )

    k = len(classes)

    if k < 2:
        raise ValueError("LR requires at least two classes")

    if counts.min() < 2:
        raise ValueError("Insufficient class support")

    with threadpool_limits(limits=1):

        Z, mean, scale, active = standardize_fit(X)

        d = Z.shape[1]

        initial = np.zeros(
            (k, d + 1),
            dtype=np.float64
        )

        # Initialize intercepts from observed class frequencies
        initial[:, d] = np.log(counts)
        initial[:, d] -= initial[:, d].mean()

        initial = initial.ravel()

        history = [
            objective_gradient(
                initial, Z, y, k, reg
            )[0]
        ]

        def callback(theta):
            history.append(
                objective_gradient(
                    theta, Z, y, k, reg
                )[0]
            )

        solution = minimize(
            objective_gradient,
            initial,
            args=(Z, y, k, reg),
            method="L-BFGS-B",
            jac=True,
            bounds=None,
            callback=callback,
            options={
                "maxiter": 100,
                "ftol": 1e-12,
                "gtol": 1e-6,
                "maxcor": 10,
                "maxls": 50
            }
        )

        parameters = solution.x.reshape(k, d + 1)

        W = parameters[:, :d].copy()
        b = parameters[:, d].copy()

        W[:, ~active] = 0.0

        # Convert coefficients back to original feature units
        coefficients = W / scale
        intercepts = b - coefficients @ mean

        final_objective, gradient = objective_gradient(
            solution.x, Z, y, k, reg
        )

        finite = (
            np.isfinite(coefficients).all()
            and np.isfinite(intercepts).all()
            and np.isfinite(final_objective)
            and np.isfinite(gradient).all()
        )

        if not finite:
            status = "NON_FINITE_RESULT"

        elif not solution.success:
            status = "OPTIMIZER_FAILED"

        elif solution.nit >= 100:
            status = "ITERATION_LIMIT"

        else:
            status = "SUCCESS"

        return {
            "implementation_version": IMPLEMENTATION_VERSION,
            "optimizer": "SCIPY_L_BFGS_B_UNBOUNDED",
            "status": status,
            "solver_success": bool(solution.success),
            "solver_status": int(solution.status),
            "solver_message": str(solution.message),

            "regParam": float(reg),
            "fit_n": int(len(X)),
            "classes": classes.tolist(),
            "class_counts": counts.tolist(),

            "feature_mean": mean.tolist(),
            "feature_scale": scale.tolist(),
            "active_features": active.tolist(),

            "scaled_coefficients": W.tolist(),
            "scaled_intercepts": b.tolist(),

            "coefficients": coefficients.tolist(),
            "intercepts": intercepts.tolist(),

            "iterations": int(solution.nit),
            "function_evaluations": int(solution.nfev),

            "objective_history": history,
            "final_objective": float(final_objective),

            "gradient_inf_norm": float(
                np.max(np.abs(gradient))
            ),

            "fit_seconds": (
                time.perf_counter() - started
            )
        }


# ==================================================
# 4. PREDICTION
# ==================================================

def predict_proba(X, model):

    X = np.asarray(X, dtype=np.float64)

    if X.ndim != 2 or X.shape[1] != 2:
        raise ValueError("Invalid prediction features")

    if not np.isfinite(X).all():
        raise ValueError("Non-finite prediction features")

    mean = np.asarray(model["feature_mean"])
    scale = np.asarray(model["feature_scale"])
    active = np.asarray(
        model["active_features"],
        dtype=bool
    )

    W = np.asarray(model["scaled_coefficients"])
    b = np.asarray(model["scaled_intercepts"])

    Z = (X - mean) / scale
    Z[:, ~active] = 0.0

    logits = Z @ W.T + b

    return np.exp(
        logits - logsumexp(
            logits,
            axis=1,
            keepdims=True
        )
    )


def predict_global(X, model):

    probabilities = predict_proba(X, model)

    classes = np.asarray(
        model["classes"],
        dtype=np.int32
    )

    max_probability = probabilities.max(
        axis=1,
        keepdims=True
    )

    ties = (
        probabilities == max_probability
    ).sum(axis=1) > 1

    predictions = classes[
        probabilities.argmax(axis=1)
    ]

    predictions[ties] = TIE

    return predictions


# ==================================================
# 5. TRAIN-ONLY MAJORITY FALLBACK
# ==================================================

def majority_fallback(labels):

    labels = np.asarray(labels)

    if len(labels) == 0:
        return UNKNOWN

    if not np.isin(labels, ALLOWED_LABELS).all():
        raise ValueError("Unsupported label")

    classes, counts = np.unique(
        labels,
        return_counts=True
    )

    winners = classes[counts == counts.max()]

    if len(winners) != 1:
        return TIE

    return int(winners[0])

