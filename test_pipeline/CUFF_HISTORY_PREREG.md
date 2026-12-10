# Cuff-history "take a new cuff" alert: pass mark (written 2026-12-10, BEFORE any model is trained or scored)

## Idea
When a cuff arrives, predict from the cuff history alone (no pleth) whether the NEXT cuff will differ by ≥ 15 SBP or ≥ 10 DBP. If it likely will, alert: "BP likely to change (up/down), take a manual cuff". The new cuff then confirms the alert or not. The alert is raised when cuff a arrives, so it always comes ≥ 15 min before the next cuff.

## Data
- **Training (NISO206 hospitals):** `data_archive/niso206_snippets/mongo_cuff_movers_cuffs.csv`. Prod Mongo, last 25 days, readings deduplicated by value change, NISO206 / NISO204 / MANUAL cuffs. Excluded: test-named admissions, the LSCF011 rig, and any admission also in the NISO101 set.
- **External validation (NISO101 patients):** `v8/out/niso101_local_cuffs.csv` + `mongo_niso101_cuffs_2026-10-23.csv` + `mongo_niso101_cuffs.csv`. These are the same 608 intervals / 75 patients as the patient-prior check, with the simulator QA admission removed. Different hospitals, mostly manual cuffs, never used for training or for choosing anything.
- **Readings kept:** SBP 60-260, DBP 30-150, SBP > DBP + 9.

## Unit
Consecutive readings a → b.
- **Training and NISO206 evaluation:** 15 min ≤ gap ≤ 240 min.
- **NISO101:** 15 min ≤ gap ≤ 24 h (as in the prior check), also reported for gap ≤ 4 h.
- **Real move:** |ΔSBP| ≥ 15 or |ΔDBP| ≥ 10.
- **Direction:** sign of ΔSBP if |ΔSBP| ≥ 15, else sign of ΔDBP.

## Features (known when cuff a arrives)
- SBP_a, DBP_a, pulse pressure;
- change from the previous reading (SBP, DBP) and minutes since it;
- mean and SD of all the patient's earlier readings;
- SBP_a − earlier mean, DBP_a − earlier mean;
- number of earlier readings.

No gap to the next cuff, no pleth, no age, no time of day.

## Model
- HistGradientBoosting with the v7 hyper-parameters: a classifier for P(real move), plus regressors for ΔSBP and ΔDBP (direction and predicted value).
- **Alert threshold τ:** set on the NISO206 patient-grouped 5-fold out-of-fold probabilities as the quantile that alerts on 20% of cuffs (a nurse-workload budget). Frozen before any evaluation below.

## Metrics
- **Precision:** the next cuff was a real move.
- **Confirmed:** a real move in the alert's direction.
- **Recall:** share of real moves that were alerted.
- **Lift:** precision / real-move rate.

**Comparators:**
- **JUMP-rank:** alert on the 20% of cuffs with the largest max(|ΔSBP_prev|/15, |ΔDBP_prev|/10), so a "big change since the last cuff" alert at the same rate.
- **JUMP rule:** |ΔSBP_prev| ≥ 15 or |ΔDBP_prev| ≥ 10, at its own rate.

## Pass mark
- **P1 (NISO206, facility-held-out 5-fold, τ fixed):**
  - lift ≥ 1.5;
  - model precision − JUMP-rank precision > 0, with the patient-bootstrap 95% CI lower bound > 0.
- **P2 (NISO101 external, model trained on all NISO206, τ fixed):**
  - lift 95% CI lower bound > 1.0 (patient bootstrap, 2000 resamples);
  - direction right on ≥ 60% of alerts that were real moves.

**Outcome:**
- **P1 and P2:** the alert ships ON (V7 `CUFF_HISTORY_ALERT=on`).
- **P1 only:** it ships in SHADOW (logged, not shown).
- **Otherwise:** not shipped.

## Results (2026-12-10, run after this file was committed in c56280c; `python test_pipeline/cuff_history_train.py <main checkout> --save`)
- Data: 50,089 NISO206/NISO204 hospital readings; 39,649 intervals; 2,314 patients; 32 facilities. Real-move rate 39.2%.
- **τ = 0.5095** (patient-grouped OOF, 20% budget), frozen before the evaluation below.
- **P1 (facility-held-out): PASS.** The model alerts on 19.5% of cuffs with precision 64.6% (lift 1.65 [1.60, 1.69]), recall 32.1%, direction 83%. JUMP-rank, at the same rate, reaches 59.7% precision; the difference is **+4.9 pts [+3.8, +6.0]**. The JUMP rule alerts on 38.1% with precision 52.3%.
- **P2 (NISO101, 608 intervals / 75 patients): PASS.**
  - Alerts on 17.4% of cuffs, precision 60.4% vs base 39.5%: lift **1.53 [1.26, 1.94]**.
  - Direction right on **89%** of caught moves; recall 26.7%.
  - Next cuff within 4 h: precision 55.2%, lift 1.47, direction 92%.
  - JUMP-rank on NISO101: precision 50.8%.
- **Outcome: ON.**
- Post-hoc description, not part of the pass mark:
  - 96% of NISO101 alerts predict a return toward the patient's earlier mean;
  - 1 of 64 caught moves went away from it.
  - The alert flags out-of-line readings; it does not foresee new trends.
