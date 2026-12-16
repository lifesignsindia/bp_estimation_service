# v7 in the Kafka pipeline

Branch `features/v7-pipeline`. BP is now produced by v7; Hb and glucose still come from the
legacy engine. One payload per patient per 15-minute slot reaches Kafka, nothing in between.

## What runs per input message

```
vitals.raw  ─►  kafka_consumer.py  ─►  process_vitals()  ─►  vitals.clinical (success | alert only)
                 facility gate            │
                 (temporary)              ├─ NISO206 / cuff  → Redis ref:{adm}   (unchanged path)
                                          │
                                          └─ NISO101 / 103 / 204 pleth epoch
                                               1. device preprocessing + legacy flat check   (unchanged)
                                               2. legacy engine → Hb, glucose only
                                               3. v7_engine.score_epoch(raw samples @ device Hz)
                                                    stage A  <1200 samples / constant → FLAT/SHORT   (dropped)
                                                    stage B  beats ≥10, template corr ≥0.90, notch → GOOD
                                                             else FAIR / POOR                        (dropped)
                                                    no cuff        → "no reference"                  (nothing)
                                                    anchor < 6 GOOD → "calibrating"                  (CALIBRATING*)
                                                    GOOD epoch      → joins the open 15-min slot
                                                    first epoch of a NEW slot closes the old one → PUBLISH

  * until the first 15-min value after a cuff, the CUFF itself is published once per slot
    (confidence CALIBRATING) — see "CALIBRATING" below
```

The device already sends one 18-second epoch (3600 samples at 200 Hz) every 180 s per
admission, so the pipeline processes every arrival. No throttling is needed.

## Timing after a cuff

| step | needs | earliest |
|---|---|---|
| CALIBRATING (the cuff value) | any non-flat epoch after the cuff | ~3 min, then once per slot |
| anchor | 6 GOOD epochs | ~18 min |
| **early first value** (`window.early: true`, `LOW`) | anchor built + 2 GOOD scored epochs in the open slot | ~21-25 min (published at once, not at the slot end) |
| first published value (`confidence: LOW`) | slot with ≥2 GOOD epochs closes | ~30–35 min |
| established (`confidence: HIGH`) | 2 consecutive counted slots | ~45–50 min |
| alert | established AND 2 consecutive slots ≥15 sys or ≥10 dia off the cuff, so earliest on the 2nd counted slot | ~45–50 min |

Slots are wall-clock aligned (`epochTime // 900`) and close only when the next epoch arrives.
A silence of ≥30 min discards the open slot rather than publishing it late.

## Published payload (same shape as before, additive fields)

```json
{
  "status": "success | alert",
  "admissionId": "...", "deviceName": "NISO101", "deviceType": "BP_SPO2", "timestamp": 1756900000,
  "reading_count": 4,                 // GOOD epochs in the slot
  "confidence": "LOW | HIGH",         // new
  "bp": { "estimated_sbp": 124, "estimated_dbp": 79, "category": "normal",
          "trend": {"trend": "Stable ->", "slope": 0.0, "readings": 3},
          "reference_sbp": 120, "reference_dbp": 80, "BP_ERROR": 0 },
  "alert": "" | "SBP" | "DBP" | "SBP+DBP",   // new; latched until the next cuff
  "sqi": { ...device sqi..., "v7_quality": "GOOD", "n_beats": 18, "template_corr": 0.95 },
  "trending": false,                  // slot median ≥15/10 off the cuff
  "morphology_change": "stable | rising | falling",   // from the slot-to-slot trend
  "window": {"start": ..., "end": ..., "good_epochs": 4, "epochs": 5, "established": true},  // new
  "hemoglobin": 9.8, "estimated_glucose": 104,  // legacy engine, mean over the slot's GOOD epochs (key renamed from "glucose" 2026-11-30)
  "pleth": {"PLETH": [...]},          // the closing epoch, 120 Hz
  "message": "...",
  ...all input _meta fields passed through (patientId, facilityId, spo2, device, ...)
}
```

### CALIBRATING (added 2026-09-28)

v7 is *cuff + morphology change since the anchor*; right after a cuff that change is ~0, so the
first model value is ~the cuff anyway, just 30 min later. So from the first non-flat epoch after
a cuff, the cuff itself is published as a normal `success` payload with `confidence: "CALIBRATING"`,
`reading_count: 0`, `estimated_* == reference_*` = the cuff, `alert` as latched (a new cuff clears
it), `window` = the current slot. At most one per wall-clock slot, and none once the first 15-min
value (`LOW`) has been published for that cuff. A new cuff restarts it with the new value.
**OFF by default since 2026-10-01** (on QA the repeated cuff value read as a stuck estimate);
`V7_CAL_PUBLISH=1` switches it back on. It is the
measured cuff, not a model output, so it does not touch v7 accuracy.

`status: alert` is emitted on **every** slot while the latch is on. A new cuff (even an identical
repeat) clears it and rebuilds the anchor.

### Early first value (2026-10-08)

After a cuff, the first value no longer waits for its slot to end: as soon as the anchor is built
and the open slot holds `V7_MIN_EPOCHS_WINDOW` (2) GOOD scored epochs, their median is published
once, as a normal `success` with `confidence: "LOW"` and `window.early: true`. It is a real v7
estimate, not the cuff. It does **not** count as a slot: `run`, the alert rule and the trend are
untouched, and the same slot still publishes its full value at its end (still `LOW`, then `HIGH`
on the next slot). One early value per cuff; a new cuff re-arms it. `V7_EARLY_FIRST=0` turns it off.

### Re-anchor rule and smoothing (2026-11-03)

**Re-anchor only on a real change.** A new cuff (device or manual) becomes the anchor only if it
differs from the anchor held by >= 15 systolic or >= 10 diastolic. A cuff inside that range keeps
the anchor, its baseline and the open slot (no re-calibration gap); it still retires a latched
alert. The newest cuff seen is the forward-only limit for replays.

**Smoothed value.** The published `estimated_*` is `anchor + 0.5 * (EMA - anchor)`, EMA = exponential
average (alpha 0.25) of the GOOD per-epoch v7 values since the anchor. One noisy slot no longer
swings the display and only half of v7's change is shown. The alert rule is unchanged: it still
reads the raw slot median (`sbp_raw` / `dbp_raw` in the engine's window), because half of a
capped 25 mmHg change could never reach the 15 mmHg breach.

Replay on the CIMS NISO101 captures (60 cuffs, 23 patients; last value published before each real
cuff vs that cuff):

| | raw slot median (before) | smoothed (now) |
|---|---|---|
| SBP within 15 | 57% | 70% |
| SBP within 15 and DBP within 10 | 47% | 55% |
| MAP within 10 | 62% | 77% |
| consecutive values >= 15/10 apart | 12% | 2% |

Repeating the anchor cuff scores about the same (60% both, MAP 80%): v7's change is mostly noise
on NISO101 (no single feature tracks BP between cuffs on this data), so the gain is from
damping that noise, not from better tracking.

### Change check: "BP may have changed - take a cuff" (2026-11-03, SHADOW until validated)

Not a BP number. With every anchor, the change check learns the patient's own baseline of three
signals from the same GOOD epochs that build the anchor: `aging_index`, `apg_b_a` (pulse-shape,
second derivative) and pleth `hr` (median and robust spread, with a noise floor). Each closed
15-min slot is turned into z-scores against that baseline. The score is the mean of the clipped z
(all three signed "BP up" = up). If |score| >= 2.1 in 2 consecutive slots in the same direction,
the check is raised: `BP may have changed (likely rising / falling) - take a manual cuff`. It stays
latched until the next cuff; any new cuff, even one inside the +-15/+-10 range, retires it. It
also reports a mean-reversion opinion (`reversion`: a reference well above / below the patient's
earlier cuffs, or 125 systolic, tends to come back). That is a second opinion only and never raises
the check.

Every closed-slot payload carries it (additive field; display and estimates unaffected):

    "change_check": {"suspected": true, "direction": "up", "score": 2.4,
                     "signals": {"aging_index": 2.9, "apg_b_a": 2.1, "hr": 2.2},
                     "reversion": "down", "mode": "shadow",
                     "message": "BP may have changed (likely rising) - take a manual cuff."}

`V7_CHANGE_CHECK=shadow` (default): computed, logged (`[CHANGE]`) and stored; the published alert
keeps the +-15/+-10 median rule. `live`: a raised check is published as `status: "alert"`,
`alert: "BP_MAY_HAVE_CHANGED"` with the message above, and replaces the median rule. `off`: not
computed.

**Evidence so far (CIMS NISO101, 67 cuff intervals, 23 patients, 28 real changes; signs and
threshold learned leave-one-patient-out).** With the threshold set for <= 20% false checks: flagged
before 7 of 28 real changes (25%) vs 7 of 39 stable intervals (18%), so it does NOT yet tell
whether BP changed (p = 0.34). When it fired before a real change, the direction was right 7/7
(10/11 at a looser threshold). Too few cases to trust either way.

**Go-live pass mark (fixed 2026-11-03, before any new data is seen).** Score on NISO101 data
collected after this date (new patients only), interval = reference in use -> next cuff, real
change = >= 15 SBP or >= 10 DBP, defaults unchanged:
1. flagged before >= 40% of real changes, AND
2. flagged before <= 20% of stable intervals, AND
3. flag rate real > stable with one-sided Fisher p < 0.05, AND
4. direction right on >= 70% of flagged real changes, with at least 15 flagged real changes.
If it passes, set `V7_CHANGE_CHECK=live`. If not, it stays in shadow; signals or thresholds are
changed only with a new pass mark written before re-testing on data not yet used.

### Cuff check and alert fixes (2026-12-10)

**Cuff check** (`vitals_standalone._cuff_check`, `EBP_CUFF_CHECK=0` turns it off). v7 measures only
CHANGE from the cuff, so a wrong cuff is carried silently - the pleth cannot tell a 120 cuff from a
150 one. The check only catches impossible or very unusual readings:

| verdict | rule | effect |
|---|---|---|
| REJECT | systolic <= diastolic, pulse pressure < 10, systolic outside 60-260, diastolic outside 30-150 | cuff packet `status: error`, `error_code: CUFF_IMPLAUSIBLE`, `alert: CHECK_CUFF`; reference unchanged |
| SUSPECT | jump >= 40 systolic or >= 25 diastolic from the last TRUSTED cuff within 6 h; or systolic outside 80-190 / diastolic outside 40-115 / pulse pressure outside 20-100, unless the previous cuff confirms it | taken as the reference; cuff packet `error_code: CUFF_CHECK`, `alert: CHECK_CUFF`; every published value then carries `status: alert`, `alert: CHECK_CUFF` and a `cuff_check` block until a confirming cuff |
| confirm | a cuff within 15/10 of the suspect cuff | clears the check; it becomes the trusted cuff |

A jump is measured against the last trusted cuff, so the correction after a bad cuff (174 -> 99,
trusted 126) is not flagged. A device re-send within 5 mmHg is still dropped as a duplicate before
the check, so it cannot confirm a suspect cuff - a manual entry or a new reading can. A cuff with no
timestamp gets the jump rule as if it were recent. On 738 NISO101-patient cuffs (74 admissions:
CIMS sheet, dashboard exports, Mongo) it rejects 1 (82/80) and flags 29 (3.9%), including the 174/99
the ward confirmed wrong and flip-flops such as 165 -> 112 -> 165 within 4 minutes.

**Alert measured since the newest cuff** (`V7_ALERT_REZERO`, default on). After a cuff inside the
re-anchor range the alert reads the pleth change SINCE that cuff (the change v7 already believed at
that moment is zeroed). Before, the drift the nurse's cuff had just answered re-raised the same
alert two slots (30 min) later. The displayed value is unchanged (still anchored on the reference
in use). Replay of the CIMS captures (`test_pipeline/replay_eval_v7.py`, 65 admissions, 110 cuffs):
alert episodes 32 -> 28, false 22 -> 20, confirmed 6 -> 4, slots carrying an alert 26.7% -> 22.9%.
The 2 lost confirmations were both re-raises 13-15 min after a within-range cuff on one patient.
Either way the alert discriminates weakly (intervals with an alert: real moves 46% vs stable 28%
before, 38% vs 25% after).

**Alert basis** stays the RAW slot median (`V7_ALERT_BASIS=raw`). Alerting on the smoothed value
was tested and rejected: 1 confirmed vs 14 false. Showing the raw value on alert slots was rejected
too: the shown (smoothed) value is closer to the next cuff on alert slots (59% vs 37% within 15).

**New payload fields** (bp block, on every published slot): `last_cuff_sbp/dbp` (the newest cuff,
which may sit inside the range and so not be the reference), `reference_updated` (did the newest
cuff become the reference), `pleth_change_sbp/dbp` (the change the alert reads, since the newest
cuff), `alert_direction` (`up` / `down` while a BP alert is latched). The alert message now states
the pleth change and both cuffs instead of implying the shown value moved 15 mmHg.

### Probe-shift detector (2026-12-10, SHADOW - failed its pass mark)

`V7_PROBE_SHIFT` = `shadow` (default: detect and log `[V7] probe shift seen`, nothing changes) /
`on` / `off`. A jump of the perfusion index (log PI >= 1.13 from the median of the last 3 good
epochs; 1.13 = 95th percentile of all consecutive CIMS jumps, chosen without BP) that holds over
the next 2 good epochs is taken as the finger moving in the probe; `on` shifts the feature anchor
by the step. Pass mark committed before the first run (header of `test_pipeline/replay_eval_v7.py`).

| criterion | shadow | on | |
|---|---|---|---|
| P1 stable intervals, SBP+-15 and DBP+-10 | 71.5% | 75.8% | pass |
| P2 false alert episodes -25% | 20 | 23 | **fail** |
| G1 real moves SBP+-15 / confirmed alerts | 45.8% / 4 | 51.4% / 3 | pass |
| G2 held epochs <= 5% | - | 3.6% | pass |
| C1 beats random-timing control mean by 2 | - | 75.8 vs 71.5 (seeds 62.5-76.8) | pass, but inside the seed range |

Detected: 79 held shifts, 100 transient jumps in 5,626 good epochs. Not shipped as `on`.

Two facts found on the way (2026-12-10):
- NISO101 has two signal levels ~50x apart (baseline ~20k / pulse ~500 counts vs ~1M / ~50k, same
  PI): 27 of 65 CIMS admissions switch between them, some 200+ times. v7's features are per-beat
  normalised, so epochs in the other level than the anchor show no larger v7 change (stable
  intervals: median |delta| 8.1 vs 7.9 mmHg, p = 0.6). The gain switching is NOT a noise source.
- Random baseline corrections alone move stable-interval accuracy between 62.5% and 76.8% on this
  data (65 admissions, 110 cuffs). Any difference under ~7 points on this scorecard is noise.

### Whole-algorithm check (2026-12-10)

`test_pipeline/compare_v7_configs.py` (paired bootstrap over admissions, 95% intervals) on the CIMS
captures, against this branch:

| change | stable: SBP+-15 and DBP+-10 | real moves: SBP+-15 | all slots: both |
|---|---|---|---|
| show 0% of v7's change (cuff only) | +12.2 [+2.8, +24.9] | -2.5 [-8.2, +1.6] | +8.4 [+1.8, +16.7] |
| show 25% (`V7_SMOOTH_SHRINK=0.25`) | +7.6 [+1.6, +18.4] | -2.8 [-7.8, 0.0] | +4.6 [0.0, +11.3] |
| **show 50% (prod)** | 71.5% | 45.8% | 53.7% (HOLD 68.7%) |
| show 75% | -5.2 [-9.2, -2.4] | -2.8 [-12.3, +4.4] | -2.4 [-5.2, +0.1] |
| show 100% | -12.6 [-21.3, -6.5] | -10.3 [-28.2, +4.6] | -6.9 [-12.3, -2.6] |
| artifact-mask DSP (36a7b04) | +0.2 [-1.0, +2.2] | +0.4 [-2.6, +3.0] | 0.0, 27 more slots (+2.7%) |
| probe shift on | +4.3 [-2.2, +11.8] | +5.6 [-0.1, +18.0] | +2.9 [-3.2, +9.9] |

Real-move accuracy is flat (43-46%) whether 0%, 25%, 50% or 75% of v7's change is shown: on NISO101
the change carries no tracking information, and showing more of it only adds error on stable
patients. The alert (raw slot median) does not depend on the display setting.

### Patient prior (2026-12-10, OFF by default - a decision, not pleth)

`V7_PATIENT_PRIOR=k` moves the displayed level k of the way from the reference in use toward the
mean of this patient's cuffs (>= 2 cuffs), capped at `V7_PRIOR_CAP` (10) mmHg, never pulling a
reading >= 140 down or <= 90 up. It is a statistical prior - BP away from a patient's usual level
tends to come back - and would give the same output with the probe off. It is shown in the payload
(`bp.prior_sbp/dbp`, already included in `estimated_*`) and never feeds the alert.

On 608 NISO101 cuff intervals (75 patients; CIMS sheet, dashboard exports, Mongo), next cuff SBP+-15
and DBP+-10: hold 64.0%, guarded prior 0.5 67.9% (+3.9, 95% CI +1.8..+6.1), real moves 8.8% -> 24.2%.
Population mean and time of day did not help. Cost: on the 22 intervals where BP moved further away
from the patient's mean, MAE 28.7 -> 31.1 (both 0% within 15). Replay of the CIMS captures vs prod:
prior 0.5 all-slots both +5.1 [+0.4, +11.1]; prior 0.5 + `V7_SMOOTH_SHRINK=0.25` +11.1 [+1.5, +21.9]
(stable +15.1, real moves -1.6 [-6.1, +1.0], MAP+-10 +5.6), still under HOLD (64.7% vs 68.7%).

### PaPaGei PPG foundation model (2026-12-10, FAILED - not used)

PaPaGei-S (Nokia Bell Labs, open weights, ~57,000 h of PPG) embeddings of NISO101 epochs, change
between the post-cuff baseline and the 30 min before the next cuff, PCA(8) + ridge, leave one patient
out, pre-registered (`v8/papagei/` in the main checkout, untracked). 61 intervals / 25 patients / 22
real moves: SBP change corr +0.03 (permutation p 0.27), direction 59% on real moves, MAE 13.5 vs HOLD
11.7, sign flips between CIMS (+0.08) and Siddaganga (-0.39). Without a cuff, absolute SBP is worse
than predicting the mean (18.6 vs 15.7). The embedding does read NISO101 pulses (heart rate across
48 patients: corr 0.84), so the setup is sound - it simply does not carry BP change on this device.

Trained on public data the same day (VitalDB 525 cases / 3,016 interval pairs, + MIMIC-II 3,412 record
pairs; plan fixed before fitting): the embedding carries little BP change even in-domain (VitalDB
GroupKFold corr +0.09 vs +0.26 for the v8 hand-made features), and on NISO101 every model fails -
VitalDB corr -0.13, VitalDB+MIMIC -0.20, VitalDB + other NISO101 patients +0.01; all with MAE above
HOLD (13.6-15.0 vs 11.7).

### v7.1: feature bug fixes, engine fixes, retrain (2026-12-10)

**Feature bugs found (bpv4.0)**, measured on 5,644 gated CIMS epochs:
- **Diastolic point.**
  - When the diastolic wave was only a shoulder, the fallback took the maximum curvature of the whole tail, which landed on the next beat's foot.
  - The timing came out bimodal: 0.15-0.40 of a beat (real) against 0.60-0.75 (wrong), with about 2/3 of epochs wrong.
  - 17% of adjacent epochs flipped between the two. When they did, `stiffness_idx` moved 50x more and v7's epoch SBP moved 8.9 vs 5.1 mmHg.
- **Notch gate.** It did almost nothing, because `find_peaks` always returns a curvature maximum: 0.3% of epochs were rejected.
- **APG waves.**
  - "a" was the first second-derivative peak found, so a small early bump gave `apg_b_a` values of +-8.
  - Missing c/d/e waves counted as 0, so `aging_index` depended on which waves happened to be detected. The detected set changed in 20% of adjacent epochs.
- **Duplicate inputs.** `ri` = aix + 1, `si_crest` = 0.1 / crest_time, `stiffness_idx` = 1 / dvp_time, so a single fiducial error counted twice.

**bpv4.1 fixes** (`FEATURE_VERSION`):
- **Diastolic point.** It is now the first concave-down second-derivative minimum after the notch, within 80% of the beat. The timing is unimodal at 0.15-0.50 of a beat, and the median adjacent-epoch change is 11 ms.
- **Notch.** It needs second-derivative prominence of at least 0.01 of the a-wave. That is the break in a label-free histogram of 1,214 beats. The gate now rejects 5.8%.
- **APG.** "a" is the largest upstroke peak, then b-c-d-e follow strictly in time order. `apg_b_a` now runs -1.37..-0.23 (1st-99th percentile). `aging_index` is NaN unless c, d and e are all found, which leaves the shadow change check on `apg_b_a` + HR.
- **Epoch guards.**
  - Reject the epoch when neither polarity puts the systolic peak in the first half of the beat. Real NISO101 polarity is clear: the margin between the two orientations is at least 0.13 in 99.5% of epochs.
  - Reject it when beat intervals alternate short/long (diastolic waves counted as beats). Not seen on real data: the short/long ratio has a median of 0.95.

**v7.1.0 model** (`models/v7`, `test_pipeline/train_v7.py`):
- **Inputs.** 12 inputs: v7.0 minus `ri`, `si_crest`, `stiffness_idx` and `aging_index`. The gate core is `aix` and `ipa`.
- **Recipe.** The same recipe as v7.0.0, applied to features recomputed from the raw waveforms (`build_train_features.py`):
  - CIMS from `model_lab/_scratch/cims_raw_cache.pkl`;
  - Siddaganga from `ebp_dashboard/pleth_capture`, since the old root `pleth_capture/` is gone.
- **NaN fill.** Medians of the NISO101 training epochs, where v7.0.0 used MIMIC.
- **Version check.** The engine refuses a model whose `feature_version` differs from `bpv4_features.FEATURE_VERSION`.

**Validation.**
- The pass mark was committed before training: `test_pipeline/RETRAIN_V71_PREREG.md`, run with `test_pipeline/fold_eval_v71.py`.
- 52 of the 65 replay admissions are also training patients, so prod v7.0.0's replay score is partly in-sample.
- The comparison therefore uses 5 patient folds: each fold's admissions are replayed with a model trained without them. The control (B) uses the same recipe on bpv4.0 features. The engine fixes are on for both.

| | B (v7.0 recipe, bpv4.0) | C (v7.1) | C - B |
|---|---|---|---|
| held-out folds, all slots SBP+-15 & DBP+-10 | 56.6% | 63.2% | +6.6 [+0.4, +14.2] |
| held-out: stable / real-move SBP+-15 | 74.7 / 49.7 | 83.0 / 50.3 | +8.2 / +0.7 |
| held-out alerts confirmed / false | 3 / 17 | 3 / 16 | |
| published slots | 959 | 889 | 93% |
| all-patient models (in-sample), all slots | 53.0% | 57.5% | +4.5 [-0.2, +9.8] |
| all-patient models, alerts confirmed / false | 5 / 24 | 2 / 17 | |

PASSED all four pass-mark tests. Read the gain carefully:
- **Source.** It comes from less noise on stable patients, not from tracking. Real-move accuracy is flat. On the CIMS training pairs with each patient held out, the predicted-vs-true ΔSBP correlation fell from 0.37 to 0.12.
- **Expected live accuracy.** About 57.5% for the shipped all-patient model. Both recipes score lower trained on all patients than in folds, because larger training sets give larger deltas. Prod v7.0.0 scores 53.3% on the same replay.
- **Still below HOLD.** All versions remain below simply holding the last cuff (67.8%).

**Engine fixes** (`v7_engine.py`):
- **Anchor window.** Only good epochs within `V7_ANCHOR_MAX_SEC` (3 h) of the first epoch after the cuff build the anchor. If the window closes, 3 or more epochs build it anyway; fewer gives no anchor until the next cuff, and any new cuff then anchors (`NO_ANCHOR`). On the replay, half of the anchors are built within 24 min, but 6 of 52 took more than 3 h. A 1 h window dropped 26% of published slots, which is why it was changed to 3 h after the replay.
- **Silence.** It is measured from the last epoch that produced features. Flat packets used to keep an open slot alive for hours, and it was then published late.
- **Breach chain.** A dropped slot, or wall-clock slots with no scored epoch, now break the consecutive-breach chain (and decay the run), so an alert can no longer latch on two breaching slots hours apart.
- **State stamp.** Redis state carries `model_id` (version | feature version | inputs). State from another model rebuilds the anchor and keeps the cuffs.
- **Sample-rate check** (`V7_RATE_CHECK`, `RATE_MISMATCH`). The pleth HR at the assumed rate must be within 0.70-1.45x the NISO101 device PR. A 120 Hz packet read as 200 Hz gives 1.67x. On 2,899 matched good CIMS epochs the median ratio is 1.01, and about 1% fall outside. An epoch at a different rate from the anchor's is also not scored.
- **Effect** (prod v7.0.0 model, old engine vs new): slots 995 -> 959, all slots 53.7 -> 53.3% [-3.3, +2.5], alerts confirmed 4 -> 5, false 20 -> 18.

### The objective: the next cuff, at least 15 min ahead (2026-12-10)

`python test_pipeline/ahead_eval.py [--lead 900]` scores the last value published at least 15 min before each next cuff against that cuff (SBP ±15 and DBP ±10), plus alerts raised by then. The CIMS replay has 75 intervals: 51 stable and 24 real moves (16 of them with SBP ≥ 15).

| | stable | real moves | all | right SBP direction | alerts: moves caught / on stable |
|---|---|---|---|---|---|
| HOLD (cuff in use) | 100% | 4% | 69.3% | - | - |
| prod v7.0.0 | 78% | 21% | 60.0% | 5/16 | 4/24 · 12/51 |
| v7.1 held-out | 82% | 21% | 62.7% | 5/16 | 3/24 · 12/51 |
| v7.1 shipped | 78% | 25% | 61.3% | 4/16 | 2/24 · 11/51 |
| v7.1 shipped + patient prior 0.5 | 80% | 33% | 65.3% | 6/16 | 2/24 · 11/51 |

**v7 does not meet the objective, before or after the retrain:**
- 15 min out, the estimate sits within about 5 mmHg of the cuff in use. On moves of 36-49 mmHg it moved about 2-4 mmHg.
- Its real-move hits are mostly small moves that the ±15 band absorbs.
- It points the right way on 5 of 16 SBP moves, below a coin flip.
- Alerts fire on 24% of stable intervals but catch only 13% of real moves, so they are anti-informative.

### Cuff-history alert: "this cuff is out of line - take another" (2026-12-10, ON)

When a cuff arrives, the patient's earlier cuffs alone (no pleth) predict whether the NEXT cuff will differ by ≥ 15 systolic or ≥ 10 diastolic (`cuff_history.py`, model `models/cuff_history/` ch1.0.0). Above the frozen threshold (0.509, which alerts on about 20% of cuffs) the alert works like this:
- The cuff response carries `alert: RECHECK_CUFF` and `error_code: CUFF_RECHECK`.
- Every published value until the next cuff carries `status: alert` and `alert: RECHECK_CUFF`, with the likely direction and value in the message.
- The next cuff confirms the alert or not, and gets its own prediction.

Rules:
- `CHECK_CUFF` takes precedence over `RECHECK_CUFF`; `RECHECK_CUFF` supersedes the change check and the v7 alert.
- An exact re-broadcast of the last reading is ignored.
- A manual repeat of the same reading retires the alert.
- A reading 1-4 mmHg off, which the pipeline treats as a duplicate for the reference, still counts as a new cuff for the history.
- Every value carries a `cuff_history` block when the mode is not `off`.

The history lives in Redis `cuffhist:<admissionId>` for 14 days after the last cuff (`CUFF_HISTORY_TTL`), longer than the 24-h reference, so a daily cuff taken just over 24 h later still has its history.

**Features:**
- SBP, DBP, pulse pressure;
- the change from the previous cuff and the minutes since it;
- the mean and SD of earlier cuffs;
- the cuff minus that mean;
- the number of earlier cuffs.

The model is HGB, a classifier plus ΔSBP/ΔDBP regressors, trained on 39,649 intervals (15-240 min) from 2,314 NISO206/NISO204 hospital patients in prod Mongo.

**Pass mark** (pre-registered in `test_pipeline/CUFF_HISTORY_PREREG.md`), scored by `python test_pipeline/cuff_history_train.py <main checkout> [--save]`:

| | alerts | precision (next cuff moved) | base rate | lift | direction right |
|---|---|---|---|---|---|
| NISO206, facility-held-out | 19.5% | **64.6%** | 39.2% | 1.65 | 83% |
| "big jump since last cuff", same rate | 20.2% | 59.7% | 39.2% | 1.52 | - |
| **NISO101 patients** (608 intervals / 75 patients, never trained on) | 17.4% | **60.4%** | 39.5% | 1.53 [1.26, 1.94] | 89% |
| NISO101, next cuff within 4 h | 18.2% | 55.2% | 37.5% | 1.47 | 92% |

Results:
- P1 PASS: the model beats the jump rule by +4.9 pts [+3.8, +6.0].
- P2 PASS. **Outcome: ON.**
- On NISO101 it catches 27% of real moves.

**What it is and is not:**
- 96% of its alerts predict a return toward the patient's usual level. It flags a reading that is out of line with this patient's own history, which is either a transient or a wrong reading.
- It does **not** foresee a new trend: 1 of 64 caught NISO101 moves went away from the patient's mean.
- It is a recheck prompt, not a deterioration early warning.

### NISO204 not processed (2026-11-10)

NISO204 packets are dropped right after device detection: no BP estimation, no SpO2 / PR
handling, no primary-device lock, and no output packet (like a facility outside the gate). Its
pleth is ~60 Hz, not the 200 Hz the DSP assumed, so every packet ended as `poor_signal` and the
null rule sent its valid SpO2 / PR as null. NISO204 cuffs were never references (only NISO206 and
manual entries are), so nothing that fed v7 is lost.

### Display flag (2026-09-28)

Every result now reaches `vitals.clinical` (`EBP_FORWARD_STATUSES`, default
`success,alert,accumulating,poor_signal,ignored,error`; set `success,alert` to go back).
Each payload carries `"display": true|false`:

| status | display | BP keys |
|---|---|---|
| `success`, `alert` (incl. `CALIBRATING`) | `true` | `bp.estimated_sbp`, `bp.estimated_dbp`, `bp.estimated_map` (integers) |
| `accumulating` (per-epoch v7 value, ~every 3 min) | `false` | `bp.Estimated_sbp`, `bp.Estimated_dbp`, `bp.Estimated_map` (capital E, integers) |
| `poor_signal`, `ignored`, `error` | `false` | no estimated BP |

The two casings are deliberate: the backend shows only lowercase `estimated_*` (exact,
case-sensitive match) and stores capital-E `Estimated_*` without showing it.

### Output contract (2026-10-20, backend integration review)

- **The output is the input packet plus our fields.** Every input field keeps its name and value
  (facilityId, patientId, the original `pleth` block, a cuff packet's `bp` block, unknown fields).
  `deviceName` / `deviceType` / `timestamp` are only added when the input lacks them. In the `bp`
  block only `estimated_sbp/dbp/map` are ours; any input bp field wins over our other bp fields.
  NISO101 packets still get `spo2.PR` added (mean of `PR_ALL`).
- **Lowercase estimates only on display packets**, so `bp.estimated_sbp > 0` (case-sensitive)
  identifies a shown estimate. Accumulating packets carry `bp.Estimated_*` for storage. All
  values are integers; MAP = `round((sbp + 2*dbp) / 3)`.
- **Range check.** A display estimate outside SBP 40-300 / DBP 20-200, or with SBP <= DBP, becomes
  `status: error`, `error_code: ESTIMATE_OUT_OF_RANGE` (env `EBP_EST_SBP_MIN/MAX`, `EBP_EST_DBP_MIN/MAX`).
- **`error_code`** on every packet: `null` for success, alert, accumulating and an accepted cuff;
  otherwise one of `CUFF_DUPLICATE`,
  `UNKNOWN_DEVICE`, `DEVICE_LOCKED`, `POOR_SIGNAL`, `FLAT_SIGNAL`, `SIGNAL_TOO_SHORT`,
  `NO_REFERENCE_CUFF`, `EPOCH_REJECTED`, `INFERENCE_FAILED`, `ESTIMATE_OUT_OF_RANGE`.
  `message` stays as human-readable detail.

- **Cuff packets only with a BP reading (2026-12-16).** A NISO206 / cuff packet with no reading (all-null
  bp block, 0/0 or a missing half), a device error (`BP_ERROR` / `bpError` non-zero, e.g. `BP_CUFF_LOOSE`)
  or the 511/255 error sentinel is not processed and sends NO payload (like NISO204); the reference is
  unchanged. These used to go out as `CUFF_EMPTY` / `CUFF_HW_ERROR` / `CUFF_SENTINEL`. A packet with a
  reading still sends its payload (new reference, or `CUFF_DUPLICATE`).

- **Null on error.** On `poor_signal` (incl. flat signal), any `error`, or a device SpO2 / PR error
  in the spo2 block (`spo2Error`/`SPO2_ERROR` non-zero, or `spo2ErrorMsg` / `prErrorMsg` not a
  `*_VALID` message, e.g. `SPO2_UNKNOWN_ERROR`, `PR_INVALID_DATA`), the packet carries SpO2, PR
  (`spo2`/`pulseRate`, or `SPO2`/`PR`) and `bp.estimated_sbp/dbp/map` as JSON `null`, keys present
  even when the device dropped them; accumulating `Estimated_*` are nulled too. Cuff readings are
  never touched and no spo2 block is invented. Such a packet has `display: false`; when it had no
  error_code it gets `SPO2_INVALID`, `PR_INVALID` or `SPO2_PR_INVALID` (this includes a 15-min
  success/alert packet, whose estimate is then null).

All of it is applied in one place, `process_vitals`.

## State

One Redis key per admission, `v7:{admissionId}`, JSON, 24 h TTL: anchor cuff + its 16-feature
anchor vector, the open slot, `run`, `hot_run`, the alert latch, the last cuff identity. It sits
next to `ref:{adm}` so pods and restarts share it.

## Configuration (env, defaults = validated prototype)

| var | default | meaning |
|---|---|---|
| `V7_MODEL_DIR` | `models/v7` | pkls + manifest + `feature_medians.json` |
| `V7_WINDOW_SEC` | 900 | slot length |
| `V7_MIN_EPOCHS_WINDOW` | 2 | GOOD epochs a slot needs to publish |
| `V7_MIN_EPOCHS_ANCHOR` | 6 | GOOD epochs to build the anchor |
| `V7_GATE_BEATS` / `V7_GATE_CORR` | 10 / 0.90 | GOOD gate |
| `V7_ALERT_SBP` / `V7_ALERT_DBP` / `V7_ALERT_PERSIST` | 15 / 10 / 2 | alert rule |
| `V7_CAP_MMHG` | 25 | max delta from the cuff |
| `V7_STALE_SEC` | 1800 | silence that discards the open slot |
| `V7_EARLY_FIRST` | 1 | publish the first value after a cuff as soon as the open slot has 2 GOOD scored epochs (0 = wait for the slot end) |
| `V7_CAL_PUBLISH` | 0 | publish the cuff as `CALIBRATING` until the first 15-min value (1 = on) |
| `V7_REANCHOR_SBP` / `V7_REANCHOR_DBP` | 15 / 10 | a new cuff re-anchors only this far from the anchor (0 / 0 = every cuff) |
| `V7_SMOOTH` | 1 | publish anchor + `V7_SMOOTH_SHRINK` x (EMA - anchor) instead of the raw slot median (0 = raw) |
| `V7_SMOOTH_ALPHA` / `V7_SMOOTH_SHRINK` | 0.25 / 0.5 | EMA weight per GOOD epoch / share of v7's change shown |
| `V7_CHANGE_CHECK` | shadow | change check: `shadow` (report only), `live` (drives the alert), `off` |
| `V7_CHANGE_THRESHOLD` / `V7_CHANGE_PERSIST` | 2.1 / 2 | change score needed / consecutive slots |
| `V7_ANCHOR_MAX_SEC` / `V7_ANCHOR_MIN_LATE` | 10800 / 3 | anchor window after the cuff / good epochs that still build a late anchor |
| `V7_RATE_CHECK` | 1 | pleth HR vs device PR (0.70-1.45x) and anchor-rate check (0 = off) |
| `CUFF_HISTORY_ALERT` | on | cuff-history alert `RECHECK_CUFF`: `on`, `shadow` (`cuff_history` block only), `off` |
| `CUFF_HISTORY_MODEL_DIR` | models/cuff_history | where the cuff-history model is loaded from |

## Decisions taken (2026-09-03)

- v7 owns BP for all three PPG devices. It is validated on NISO101 only; NISO103 (auto-sensed
  Hz, int8 wraparound fix kept) and NISO204 run unvalidated.
- Hb/glucose: legacy engine, `HB_BIAS_G_DL` still applied.
- Poor/flat epochs inside a slot are dropped, not published. Flat-line handling for the ward
  is the backend's job.
- No estimate without a cuff. First alert ~1 h after the cuff. (2026-09-28: the cuff itself is
  now shown as `CALIBRATING` from ~3 min after it, until the first 15-min value.) Alerts latch until a new cuff.
- Kept as-is, still temporary: the facility gate (`EBP_ALLOWED_FACILITY`, default
  `CF1315821527` only since 2026-09-05, `CF1315821527,CF199221737` since 2026-09-28, `CF1315821527,CF199221737,CF965742886,CF1094500946` since 2026-10-29; comma-separate to add, empty to disable) and the Mongo
  shadow sink (`MONGO_SINK_ENABLED`).
- 2026-09-28 cuff path: `0/0` (or any zero half) is "no reading" and ignored. A non-manual cuff
  within 5 mmHg of the stored reference is a re-send and keeps the stored reference AND its
  timestamp (the old 15-min cooldown never fired under v7, so monitors that re-broadcast their
  last NIBP, e.g. LEPU, rebuilt the anchor on every packet). Consequence: a same-value DEVICE cuff
  no longer clears an alert; a MANUAL entry, or a changed value, still does.
- The cuff path (dedupe of identical re-sends within 15 min) was otherwise unchanged. v7 keys the cuff by
  its `epochTime`; a repeat that the dedupe lets through still clears the alert.

## Test

```
python test_pipeline/test_v7_pipeline.py
```

Runs `process_vitals` against fakeredis with real NISO101 epochs from
`ebp_dashboard/pleth_capture`: one payload per slot, dropped bad epochs, payload shape, anchor
rebuild, forced-alert latch and release, cuff check, alert re-zero, probe shift, anchor window,
silence with flat packets, breach chain, model stamp, sample-rate check.

Accuracy on the real captures: `python test_pipeline/replay_eval_v7.py [--set KEY=VAL ...]`
(scorecard vs the next cuff) and `python test_pipeline/compare_v7_configs.py --alt KEY=VAL`
(is a change really better - paired bootstrap). Feature caches go to `test_pipeline/out/`, one per
feature version (`replay_feat_cache_<FEATURE_VERSION>.pkl`). Retrain: `build_train_features.py` then
`train_v7.py`; patient-held-out comparison: `fold_eval_v71.py`.

## Image

`.dockerignore` now excludes dashboards, analysis, captures, databases, `.pem` keys and docs.
The image needs only: `kafka_consumer.py vitals_standalone.py v7_engine.py bpv4_features.py
inference_engine.py mongo_sink.py config.py processors/ models/ requirements.txt`.
