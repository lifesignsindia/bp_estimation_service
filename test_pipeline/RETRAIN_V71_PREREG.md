# v7.1 retrain — pass mark (written 2026-12-10 BEFORE any v7.1 model is trained or scored)

## What changes
- **Features bpv4.1** (`bpv4_features.py`):
  - diastolic point = first concave-down 2nd-derivative minimum after the notch, within 80% of the beat;
  - a notch must have 2nd-derivative prominence of at least 0.01 of the beat's a-wave;
  - `aging_index` is NaN unless the c, d and e waves are all found;
  - polarity guard;
  - short/long beat-interval guard.
- **Model inputs:** drop the exact duplicates `ri` (= aix+1), `si_crest` (= 0.1/crest_time) and `stiffness_idx` (= 1/dvp_time). Drop `aging_index` because it is now mostly NaN. 12 inputs remain.
- **Recipe:** the recipe of `model_lab/freeze_v7_single.py` (HGB, level pairs, symmetrised, CIMS + Siddaganga) applied to features recomputed from raw waveforms. The NaN-fill medians come from the NISO101 training epochs instead of MIMIC.
- **Engine fixes:**
  - anchor window of 1 h (at least 3 late epochs, otherwise no anchor);
  - silence is measured from the last epoch that produced features;
  - a dropped or skipped slot breaks the consecutive-breach chain;
  - state is stamped with the model and feature version;
  - sample-rate check (pleth HR vs device PR, anchor rate).

## Variants
- **A:** prod v7.0.0 as shipped, with bpv4.0 features. It was trained on some of the replay patients, so it is a reference only.
- **B (control):** the recipe below on bpv4.0 features with the 16 v7.0 inputs.
- **C (candidate):** the recipe below on bpv4.1 features with 12 inputs.

## Honest comparison of B vs C
- **Folds:** every patient (training cohorts plus replay admissions) is split into 5 folds by a hash of the admission id.
- **Training:** for each fold, a model is trained on the training patients outside the fold.
- **Replay:** each fold's admissions are replayed through the engine with that fold's model (`replay_eval_v7` captures, 200 Hz).
- **Scoring:** against the NEXT cuff. HOLD is scored on the same slots. Paired bootstrap by admission, 2000 resamples.
- **Engine:** the same current engine settings for B and C, with the engine fixes ON for both.

**Primary metric:** all published slots, SBP ±15 AND DBP ±10 against the next cuff (`all_both`).

**Alerts:** confirmed episodes and false episodes, per the v7 acceptance criterion.

## Pass mark for C (v7.1) to replace v7.0.0 in models/v7
- **P1:** `all_both` for C minus B is at least 0, and its 95% CI lower bound is at least −3.
- **P2:** false alert episodes for C are no more than B + 1.
- **P3:** confirmed alert episodes for C are no fewer than B − 1.
- **P4:** published slots for C are at least 80% of B's. The stricter notch gate must not starve the output.

**PASS = all four.**

**If C fails:** the feature fixes stay in the code but are not used. models/v7 keeps v7.0.0, and `bpv4_features.py` must then keep producing bpv4.0 for it, so the fix is reverted or put behind a version switch.

**Secondary, not part of the pass mark:**
- leave-one-patient-out on the training pairs: correlation of predicted and true ΔSBP, and direction accuracy on |ΔSBP| ≥ 10;
- adjacent-epoch |ΔSBP| noise on the replay captures.

## Engine fixes alone
Prod model A, engine fixes OFF vs ON, scored with a paired bootstrap on the same replay. These are correctness fixes, so they ship unless false alerts rise by more than 2 or `all_both` drops with a CI entirely below 0.

## Addendum (after the first run, same day)
- **Anchor window.** It was first run at 1 h. The replay showed 1 h dropped 26% of published slots: anchors took a median 24 min to build, but 6 of 52 took more than 3 h. The default was changed to 3 h, a choice based on slot cost and not on accuracy. Everything was re-run at 3 h.
- **Re-anchor fix.** A cuff now always re-anchors after a failed anchor window. The test suite caught this gap. Everything was re-run with the fix.
- **Final result** (`test_pipeline/out/fold_eval_final.txt`):
  - P1: +6.6 [+0.4, +14.2]
  - P2: false 17 -> 16
  - P3: confirmed 3 -> 3
  - P4: slots 889 / 959 = 93%
  - **PASS.**
- **Secondary.** The leave-one-patient-out tracking correlation on the training pairs is weaker for C (0.12 vs 0.37). On the replay, the gain is on stable intervals.
