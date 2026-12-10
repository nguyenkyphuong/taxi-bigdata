# Research Protocol — Task 12d Amendment

- Source protocol: V1.0
- Amendment ID: TASK12D-A01
- Run ID: task12d_2e27c68887b1
- Created UTC: 2026-12-10T16:33:20.479978+00:00
- Scope: Baseline Logistic Regression implementation
- Status: Prepared for project-owner review

## 1. Implementation adaptation

The original regional multinomial Logistic Regression
method is retained.

Spark MLlib is the reference implementation.
The scalable implementation uses SciPy L-BFGS-B
without bounds within Spark executors.

This is an implementation adaptation, not an exact
software-level reproduction of the original paper.

## 2. Evidence

- Pilot regions: 1,502.
- Unique regional model fits: 1,725.
- Pilot fit failures: 0.
- Numerical equivalence: 15/16 tested configurations.
- Prediction agreement: 100% in reference comparisons.
- The non-equivalent configuration used regParam=0.
- Complete separation was confirmed for that region.
- Regularized reference configurations passed the
  existing numerical equivalence criteria.

These results do not establish universal equivalence
across all regions.

## 3. Selected configuration

- Minimum support: 10 records.
- Minimum observed classes: 2.
- Minimum support per observed class: 2.
- L2 regularization: 0.01.
- Maximum iterations: 100.
- Fit intercept: enabled.
- Training-only centered sample standardization.
- SciPy ftol: 1e-12.
- SciPy gtol: 1e-6.
- No class weighting or resampling.

## 4. Selection procedure

Nine support-regularization combinations were
evaluated using fit and validation only.

The configuration was ranked first using the
estimated six-month mean region accuracy,
with stratified sampling weights and calibration
using known validation-region counts.

Validation-only regions were assigned UNKNOWN
and counted as incorrect.

This weighted estimate is a pilot selection metric,
not an observed full-population accuracy.

## 5. Official training population

After configuration selection, refit on the entire
original 80% train split, combining fit and
validation subsets without creating a new split.

- Full train records: 74,385,047.
- Train month-region pairs: 272,414.
- Eligible LR models: 68,901.
- Maximum regional support: 56,340.

The independent test split remains reserved for
official evaluation.

## 6. Feasibility

September fit/validation stress test:

- Fit records: 9,922,015.
- Successful LR fits: 11,337.
- Fit failures: 0.
- Submit wall time: 337.04 seconds.
- Executor containers: 2.
- Python workers: 4.

Full-train planning estimate: 34.79 minutes.
Safety-factor scenario: 104.38 minutes.
Runtime budget: 240 minutes.

These are planning estimates, not measured
full-training or full-evaluation execution times.

## 7. Unchanged research constraints

- Month-region routing.
- Latitude and longitude features.
- Original train/test split.
- Global service label mapping.
- Train-only majority fallback.
- UNKNOWN and TIE handling.
- No test-driven configuration adjustment.
- No Random Forest training during Task 12d.

## 8. Outstanding limitations

- Numerical equivalence was tested on a bounded
  set of regions.
- Full-train maximum regional support exceeds
  the maximum support tested during the stress test.
- Full-run prediction and artifact persistence
  costs remain to be measured.
- The original protocol remains preserved.

## 9. Approval

The project owner approved continuing with the
faster adapted implementation, subject to
validation evidence.

The complete amendment should be reviewed and
approved before official test evaluation.
