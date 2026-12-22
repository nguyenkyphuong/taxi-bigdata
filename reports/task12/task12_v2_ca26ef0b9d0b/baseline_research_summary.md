# Taxi Big Data — Baseline V2

## Acceptance

Technical acceptance: PASS.

Exact reproduction of the paper's reported
accuracy has not been established.

Evaluation type: post-hoc internal evaluation
on the frozen Task 10 split.

## Training

- Records: 74,385,047
- Month-region pairs: 272,414
- Successful LR models: 134,374
- Single-class models: 138,040
- Fit failures: 0

## Results

| Metric | V1 | V2 |
|---|---:|---:|
| Mean region accuracy | 58.1123% | 59.6361% |
| Pickup accuracy | 91.4464% | 91.4734% |
| Macro F1 | 62.6457% | 62.7614% |
| Dominant agreement | 66.2518% | 66.9451% |

Primary metric improvement: +1.5238 pp.

Numerical gap versus paper: -25.3639 pp.

## Interpretation

Relaxing the minimum support restrictions
improved the original baseline.

The original split, feature definition,
grid and regularization were preserved.

The primary evaluation includes all test regions.

Geographic and covered-only sensitivity
results must not replace the primary metric.

The paper does not disclose sufficient details
to establish exact methodological equivalence.

## Remaining model limitations

Uber recall: 9.6612%.

Uber predicted as Yellow: 78.7013%.

High pickup accuracy does not imply balanced
classification performance across services.

Class imbalance is a priority hypothesis
for the subsequent improvement stage.

## Research integrity

Preserve V1, V2, the original dataset,
frozen split and all diagnostic evidence.

The original test is not an independent
confirmatory test for V2.

Do not select new model configurations
using the frozen official test.

## Next stage

Conduct controlled improvement experiments
using the original training pool.

Compare Random Forest and other improvement
strategies against LR V2 on identical
validation populations and metrics.
