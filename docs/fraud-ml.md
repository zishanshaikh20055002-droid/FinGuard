# Offline fraud research baseline

## Scope and safety

This is an offline research pipeline. It is not called by `create_transaction()`, does not alter `RiskProvider`, does not write `RiskDecision`, and does not participate in authorization, ledger posting, idempotency, or reversal. The existing provider remains deterministic development rules and unavailable in production. Redis features are asynchronous projections; their availability or freshness is not assumed at authorization time.

## Data source and acquisition

The intended initial benchmark is PaySim 1, a synthetic mobile-money simulator dataset at [Kaggle: PaySim1](https://www.kaggle.com/datasets/ealaxi/paysim1). Synthetic labels and simulator behavior are not evidence of performance on real bank fraud. Check the license and access conditions on Kaggle for the exact downloaded version; follow Kaggle authentication and terms. This repository does not download data or bypass access controls.

Acquire the dataset through Kaggle's normal authenticated UI/CLI and place the CSV outside Git:

```powershell
New-Item -ItemType Directory -Force data/raw/paysim | Out-Null
$env:FINGUARD_FRAUD_DATASET_PATH = (Resolve-Path 'data/raw/paysim/PS_20174392719_1491204439457_log.csv').Path
```

The optional Kaggle CLI is not installed by this pipeline. If using it, configure credentials through its private documented mechanism; never paste credentials into shell history, this repository, or chat. The selected CSV's actual schema is checked. `FINGUARD_FRAUD_DATASET_PATH` may point to another valid local copy.

Install the optional ML dependency group only when ready to train:

```powershell
python -m pip install -e '.[ml,dev]'
$env:PYTHONPATH = 'backend'
python -m app.ml.cli audit
python -m app.ml.cli train
```

Run from the backend import environment used by existing `app.*` commands. Outputs are local under ignored `artifacts/fraud-baseline/`; raw, interim, processed data and model artifacts are ignored by Git. No training result is claimed until the command completes against an authorized dataset.

## Adapter, validation, provenance

The standard-library CSV adapter requires identifying, amount, balance, type and label columns. It validates every row and fails closed with its source row number on malformed values; invalid rows are never silently filtered. Steps must be nonnegative and chronologically ordered. PaySim has no event ID, so exact duplicate transfer rows across all columns fail closed. Repeated transfers with the same accounts and amount but differing row values are retained. A successful audit has zero invalid rows and duplicate transfer records and reports SHA-256, byte size, source rows, raw types/nulls, transfer/excluded counts, labels, time range and prevalence. Nonpositive amounts are counted by transaction type. PaySim has zero-amount CASH_OUT anomalies; they are retained and reported because only TRANSFER rows enter this positive-amount model. A zero or invalid TRANSFER amount still fails validation. No source rows are silently dropped or rewritten.

Only `TRANSFER` rows enter the wallet-to-wallet model. Other operations are excluded and reported. `isFraud` is the target; `isFlaggedFraud` is validated as a rule output and forbidden as input. Account IDs are aggregation keys only. PaySim has no reliable ISO currency, so amounts remain simulated units, never FinGuard minor units.

The local provenance manifest includes source URL, checksum, size, counts, type frequencies, time range, acquisition timestamp and license metadata. The audit records ordered feature distributions and exact chronological split ranges. Sampled feature quantiles are marked sampled; means/min/max and null counts cover every retained transfer. The manifest and audit report remain under ignored data/raw/.

## Feature contract and point-in-time rules

Feature schema **`paysim-transfer-hourly-v1`**, in exact model input order:

1. `transaction_amount_sim_units`
2. `source_outgoing_count_60m`
3. `source_outgoing_amount_60m_sim_units`
4. `source_outgoing_amount_24h_sim_units`
5. `source_outgoing_amount_7d_sim_units`
6. `source_average_outgoing_amount_24h_sim_units`
7. `source_maximum_outgoing_amount_24h_sim_units`
8. `source_unique_counterparties_24h`
9. `source_transaction_amount_variance_7d_sim_units_squared`
10. `source_total_transaction_count_7d`
11. `destination_incoming_count_60m`
12. `destination_incoming_amount_60m_sim_units`
13. `destination_incoming_amount_24h_sim_units`
14. `destination_total_transaction_count_7d`

The account activity statistics map to the definitions in `app.features.definitions`. The online calculator itself requires real UTC datetimes, UUID accounts and ISO currency, so applying it to PaySim would require fabricated timestamps/currencies. The offline calculator preserves the shared registry's aggregations and half-open window semantics while expressing windows as steps (one step is one simulated hour): 60m is the immediately preceding step; 24h and 7d are 24 and 168 steps. The 60-second and 15-minute windows are impossible to reconstruct and excluded. No 7-day incoming sum is included because the online registry does not define one. Transaction amount exists on the FinGuard request contract, but PaySim amounts are simulated units. No currency, balance, type, account ID or preexisting rule result is a classifier column.

History uses only prior transfer events, matching this wallet-transfer model's domain. Every transfer in a step is scored before any event from that step updates account history. Thus row ordering within an hour cannot leak same-hour events. Earlier validation history can contribute to later validation/test feature values as observable history; labels never enter history. The current transaction is not applied before its own vector is built.

## Splitting, training, evaluation

Splits use unique transfer steps, not shuffled rows: earliest 70% train, next 15% validation, final 15% test. Exact exclusive integer boundaries are written to the manifest. Training stops if a partition has fewer than 10 positives or no negatives. All partition label counts are reported. Features are generated chronologically across boundaries, without using labels.

Optional CPU baselines use seed `20261031`: dummy prior classifier; logistic regression with median imputation, standard scaling, balanced class weights and bounded iterations; and bounded scikit-learn gradient boosting with median imputation and inverse-frequency training weights. No resampling occurs. Preprocessing fits on the training partition only.

Candidates are compared using validation average precision, then F2. The threshold is selected on validation by F2 (beta=2), with a deterministic higher-threshold tie break. The test set is evaluated only after candidate and threshold selection and only for the selected model. Reports include precision, recall, F1/F2, ROC-AUC, average precision, confusion matrix, FPR/FNR, Brier score, validation threshold sensitivity, PR curves, validation calibration bins, validation permutation importance, training feature mean/median/p95 by label, and false-positive/negative source row numbers. False negatives are missed simulated fraud; false positives are legitimate transfers potentially challenged or blocked. No production cost matrix is asserted. Importance is not causal attribution.

Probability calibration and SHAP are not implemented in this first offline baseline; calibration plots and Brier score are diagnostics only, not proof of calibrated probabilities. A CPU inference benchmark reports p50/p95 latency and throughput for one, 32, and 256 row batches on the local machine; it is a local measurement, not a production latency guarantee.

## Artifacts and loader

Training produces ignored `.joblib` estimators, `model-manifest.json`, `dataset-manifest.json`, `feature-schema.json`, `training-config.json`, `evaluation-report.json`, and `feature-importance.json`. The model manifest records source fingerprint, counts, boundaries, feature schema/order, preprocessing, settings, seed, Python/NumPy/scikit-learn versions, training time, metrics, inference benchmark and artifact hashes. Peak process memory is not instrumented in this first implementation; training time and local inference performance are measured. Complete acquisition date and terms before publication. Do not commit raw data or model binaries.

`OfflineFraudModel` accepts only a mapping in exact schema order and rejects missing, unexpected, reordered, boolean, invalid-type, NaN and infinite values. It returns a probability and model/schema metadata with a score timestamp. `load_artifact` requires a caller-provided SHA-256 and matching schema metadata. Joblib is pickle-based: load only locally generated, hash-pinned, trusted research artifacts. No API route or financial service calls this interface.

## Current acquisition status

At implementation time, there was no local PaySim CSV or `FINGUARD_FRAUD_DATASET_PATH`, and Kaggle CLI was absent. Therefore no provenance values or benchmark metrics exist yet. Deterministic unit fixtures test validation, transfer-only selection, chronological splitting, same-hour exclusion and offline schema validation only; they are not benchmark training data.
