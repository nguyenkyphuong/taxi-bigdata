# Taxi Big Data — Baseline Protocol V2

## Status

- Version: 2.0.0
- Created: 2026-12-11T10:32:01.539813+00:00
- Method: Corrected paper-inspired regional LR
- Original protocol SHA256: 879291e334d92345a6568c54d88a2667475f50d2c889e7a50432b7dca6e4469f
- Diagnostic amendment SHA256: cb334c05ad65430c3ab60f05220dd1c16bb7d7139a8e886371041c1104be7884
- Exact paper reproduction: NOT ESTABLISHED

## Research findings

The original validation mean region accuracy was
58.111574%.

The relaxed eligibility experiment achieved
59.629367%.

All 40,501 additional evaluated regions were fitted
successfully in the diagnostic experiment.

The implementation comparison showed identical
predictions on the bounded MLlib reference pilot.

The original validation policy ceiling was 70.2317%.

These findings do not establish the exact method
used in the source paper.

## Data and spatial scope

Preserve the original raw data, preprocessing snapshot,
Task 9 grid and Task 10 grouped monthly split.

Grid resolution remains 0.001 degrees.

Primary evaluation includes all test regions.

NYC-intersect results are reported as a separately
identified geographic sensitivity analysis.

No record is removed to optimize accuracy.

## Training

Train on the complete original training pool.

Features: pickup latitude and longitude.

Labels:
- Yellow: 0
- Green: 1
- Uber: 2

Fit independent models by pickup_month and region_id.

Minimum observations: 2.
Minimum observed classes: 2.
Minimum observations per observed class: 1.

Multinomial logistic regression.
Fit intercept: true.
Standardization: true.
L2 regularization: 0.01.
Maximum iterations: 100.
No class weighting or resampling.

Retain original optimizer and objective.

Single-class regions use constant predictions.
No-training regions return UNKNOWN.
Optimizer failures use train-only majority.
Exact ties return TIE.

## Evaluation

Primary:
Unweighted mean of per-region pickup accuracy
within each month, then equal average across months.

UNKNOWN and TIE count as incorrect.

Secondary:
- Pickup-weighted accuracy
- Macro F1
- Dominant-region agreement
- Train-only regional majority
- Prediction coverage
- Training coverage
- Fit failures
- Geographic sensitivity

Report dominant agreement independently from
pickup classification accuracy.

Use unique actual dominant labels for dominant
agreement and disclose excluded ground-truth ties.

Report covered-only and LR-fitted results with
their explicit region and record denominators.

## Test exposure

The original official test has already been examined
in previous research.

V2 decisions are based on internal diagnostics.
The official split remains frozen for comparability.

V2 results on this test must be described as
post-hoc internal reevaluation, not an independent
confirmatory experiment.

## Interpretation

Achieving 85 percent is not a technical acceptance
requirement.

Different evaluation populations and target definitions
must not be presented as directly comparable accuracy.

The paper does not disclose sufficient methodological
details to establish exact replication.

## Evidence

- logs/baseline_recovery/20261211_080853_061273/e1_implementation_085148_826854/implementation_audit.json: 11d8539b82b40e08314705cd902b82ec076b71d9c63f4b4fdfcb87bd52825a96
- logs/baseline_recovery/20261211_080853_061273/e2_hyperparameters_085818_454657/hyperparameter_audit.json: 33048cbeb874854089973fe4cffb8e32c8649b4eb9104a15705ee9f59b7c0919
- logs/baseline_recovery/20261211_080853_061273/e3_split_evaluation_090644_672747/split_evaluation.json: 8cf6f8a19dc3eb0b5512c4899a6bb4c8c955d39372a12b18d99b284bcfe7b194
- logs/baseline_recovery/20261211_080853_061273/e4_evaluation_audit_092124_758941/evaluation_audit.json: ddb0b80eda83477a4e3ee12a50830a1bcb60926251a4e1f5a7874aaa32dd1adf
- logs/baseline_recovery/20261211_080853_061273/e5_geographic_audit_093110_203018/geographic_audit.json: 6527c08b558c27fe67e5d4e45bbb7eb530bfe11d123455f45f4a0552deb1361a
- logs/baseline_recovery/20261211_080853_061273/e6_label_denominator_094104_610729/label_denominator_audit.json: 748d1ce94bbd7bdec0306b7b472c57345e1de2073986a23e33a168d5825c0ebd
- logs/baseline_recovery/20261211_080853_061273/e7_sparse_lr_101128_146673/sparse_lr_audit.json: 852cb0d30348598a157758e2937f49e4e805db8dded79ab78368d78a686b0df1
- logs/baseline_recovery/20261211_080853_061273/baseline_v2_preparation_103110_617615/training_profile.json: 2f4c8c3ac84759dee8395ab22832c31389855d503d08c2328549b5584a93642b
