"""v7 BP engine for the Kafka pipeline.

This is the production port of ``ebp_dashboard/v7_runtime.py`` (the isolation-dashboard
prototype). The scoring logic, gate, anchor, 15-minute windows and alert latch are the same;
what changed is where the state lives and how the result is consumed:

    dashboard prototype                     pipeline (this file)
    ----------------------------------      ------------------------------------------------
    per-process dict + SQLite autosave      Redis, one JSON blob per admission (``v7:<adm>``)
    snapshot drawn on every epoch           the pipeline emits ONLY when a 15-minute window
                                            closes; per-epoch results are logged, never published
    poor/flat epochs shown as a state       poor/flat epochs are DROPPED from the window

CONTRACT
    eng = V7Engine(store)                           # store: redis-like (get / setex / delete)
    res = eng.score_epoch(adm, samples, fs, ts, ref_sbp, ref_dbp, ref_ts, extras=(hb, glu))

    ``res["window"]`` is None for every epoch except the first epoch of a NEW 15-minute slot,
    when it carries the closed slot's median (if the slot had >= V7_MIN_EPOCHS_WINDOW good
    epochs) — that is the one moment the pipeline publishes.

MODEL
    v7 is a DELTA model: median(features in slot) - median(features right after the cuff)
    -> +-25 mmHg change on top of the live cuff. Without a cuff there is no estimate. Only
    GOOD epochs (beats >= 10, template corr >= 0.90, dicrotic notch found) build the anchor or
    enter a window.

ANCHOR RULE (2026-10-12)
    A new cuff re-anchors ONLY if it differs from the anchor held by >= 15 systolic or >= 10
    diastolic (V7_REANCHOR_SBP / V7_REANCHOR_DBP), manual entries included. A cuff inside that
    range keeps the anchor, its learned baseline and the 15-min run (no re-calibration gap), but
    it is still a fresh measurement: it retires a latched alert and restarts the breach count.
    The newest cuff seen, anchored or not, is the forward-only limit for stale replays.

    Trained on MIMIC (19 patients, 464 pairs); day-5 blind run on CIMS caught
    5 of 8 real moves 1.5-5.2 h early at 50% precision. See docs/V7_PIPELINE.md.

Everything here is best-effort against Redis: a store failure degrades to "no state", never an
exception into process_vitals.
"""
import os
import sys
import json
import time

import numpy as np

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import bpv4_features as V   # noqa: E402  (same DSP as the validated prototype)
import v7_change as C       # noqa: E402  ("BP may have changed - take a cuff" check)

MODEL_DIR     = os.getenv("V7_MODEL_DIR", os.path.join(_HERE, "models", "v7"))
WINDOW_SEC    = int(os.getenv("V7_WINDOW_SEC", "900"))        # wall-clock slot length
MIN_EP_WINDOW = int(os.getenv("V7_MIN_EPOCHS_WINDOW", "2"))   # good epochs a slot needs to count
N_ANCHOR      = int(os.getenv("V7_MIN_EPOCHS_ANCHOR", "6"))   # good epochs to build the anchor
ALERT_SBP     = float(os.getenv("V7_ALERT_SBP", "15"))
ALERT_DBP     = float(os.getenv("V7_ALERT_DBP", "10"))
ALERT_PERSIST = int(os.getenv("V7_ALERT_PERSIST", "2"))       # consecutive breaching slots
CAP           = float(os.getenv("V7_CAP_MMHG", "25"))
GATE_BEATS    = int(os.getenv("V7_GATE_BEATS", "10"))
GATE_CORR     = float(os.getenv("V7_GATE_CORR", "0.90"))
STALE_SEC     = int(os.getenv("V7_STALE_SEC", "1800"))        # gap that discards an open slot
STATE_TTL     = int(os.getenv("V7_STATE_TTL", "86400"))       # Redis TTL, same as the cuff ref
MIN_SAMPLES   = int(os.getenv("V7_MIN_SAMPLES", "1200"))
# Until the first 15-min value after a cuff, publish the CUFF itself (confidence CALIBRATING) once
# per wall-clock slot. OFF by default since 2026-10-01 (the ward read the repeated cuff value as a
# stuck estimate); V7_CAL_PUBLISH=1 turns it back on.
CAL_PUBLISH   = os.getenv("V7_CAL_PUBLISH", "0").strip().lower() not in ("0", "false", "no", "off", "")
# First value after a cuff: publish as soon as the anchor is built AND the open slot holds
# MIN_EP_WINDOW good scored epochs, instead of waiting for the slot to end (saves up to 15 min).
# It does NOT count as a slot (run / alert / trend untouched); the slot still publishes at its end.
EARLY_FIRST   = os.getenv("V7_EARLY_FIRST", "1").strip().lower() not in ("0", "false", "no", "off", "")
# Re-anchor rule: a new cuff moves the anchor ONLY if it differs from the anchor held by
# >= V7_REANCHOR_SBP systolic or >= V7_REANCHOR_DBP diastolic. A cuff inside that range is still
# a fresh measurement - it retires a latched alert - but the anchor, its learned baseline and the
# 15-min run are kept, so v7 keeps publishing without a re-calibration gap. Applies to manual
# entries too. V7_REANCHOR_SBP=0 and V7_REANCHOR_DBP=0 restore "every cuff re-anchors".
REANCHOR_SBP  = float(os.getenv("V7_REANCHOR_SBP", "15"))
REANCHOR_DBP  = float(os.getenv("V7_REANCHOR_DBP", "10"))
# Output smoothing (2026-11-03): the published value is anchor + SHRINK * (EMA - anchor), where
# EMA is an exponential average (alpha SMOOTH_ALPHA) of the GOOD per-epoch v7 values since the
# anchor, instead of the raw slot median. One noisy slot no longer swings the display, and only
# half of v7's change is trusted. Replay of this engine on the CIMS NISO101 captures (60 cuffs,
# 23 patients, last value before each cuff vs that cuff): SBP +-15 57% -> 70%, SBP +-15 and DBP
# +-10 47% -> 55%, MAP +-10 62% -> 77%, slot-to-slot swings >=15/10 12% -> 2%. The alert rule still
# reads the raw slot median, which is returned too (sbp_raw / dbp_raw). V7_SMOOTH=off restores the
# raw slot median as the published value.
SMOOTH        = os.getenv("V7_SMOOTH", "1").strip().lower() not in ("0", "false", "no", "off", "")
SMOOTH_ALPHA  = float(os.getenv("V7_SMOOTH_ALPHA", "0.25"))
SMOOTH_SHRINK = float(os.getenv("V7_SMOOTH_SHRINK", "0.5"))
# Alert basis (2026-12-10). "raw" = the raw slot median (the validated rule); "ema" = the smoothed
# per-epoch average v7 publishes, before the half-shrink. Both are compared with the CUFF IN USE.
ALERT_BASIS   = os.getenv("V7_ALERT_BASIS", "raw").strip().lower()
# After a cuff INSIDE the re-anchor range the alert measures the pleth change SINCE THAT CUFF: the
# change v7 already believed in at that moment is zeroed. Without it a drift that the nurse's cuff
# had just answered re-raised the same alert two slots (30 min) later. A cuff that re-anchors
# zeroes it anyway. V7_ALERT_REZERO=0 restores "always measured from the anchor".
ALERT_REZERO  = os.getenv("V7_ALERT_REZERO", "1").strip().lower() not in ("0", "false", "no", "off", "")
# Probe-shift detector (2026-12-10). A finger that moves in the probe changes the contact pressure:
# the perfusion index (pulse / baseline light) jumps and the pulse SHAPE changes with it, which the
# delta model would read as a BP change. A jump of |log PI| >= PROBE_SHIFT_T against the median of
# the last PS_PRE good epochs that HOLDS over the next PS_POST good epochs is a probe shift; "on"
# shifts the feature anchor by the step (median after - median before), so the step itself is not
# read as BP and later changes still are. The epoch that opens a candidate step is held out of the
# slot while it is judged. T = 1.13 is the 95th percentile of that jump over all consecutive good
# CIMS NISO101 epochs (chosen without looking at BP). off | shadow (detect + log only) | on.
PROBE_SHIFT   = os.getenv("V7_PROBE_SHIFT", "shadow").strip().lower()
PROBE_SHIFT_T = float(os.getenv("V7_PROBE_SHIFT_T", "1.13"))
PS_PRE, PS_POST, PS_GAP = 3, 2, 1200
# Patient prior (2026-12-10). The displayed level moves V7_PATIENT_PRIOR of the way from the reference
# in use toward the mean of this patient's cuffs (>= 2 cuffs), capped at PRIOR_CAP mmHg, and never
# pulls a reading >= 140 down or <= 90 up. A STATISTICAL prior (BP away from a patient's usual level
# tends to come back) - not pleth: it is reported as prior_sbp/prior_dbp and never feeds the alert.
# 608 NISO101 cuff intervals (75 patients): next-cuff SBP+-15 and DBP+-10 64.0% -> 67.9% at 0.5
# (+3.9, 95% CI +1.8..+6.1); on deteriorating patients (moving away from their mean) MAE 28.7 -> 31.1.
# 0 = off (default).
PATIENT_PRIOR = float(os.getenv("V7_PATIENT_PRIOR", "0"))
PRIOR_CAP     = float(os.getenv("V7_PRIOR_CAP", "10"))
TREND_HIST    = 5                                             # slots kept for the trend field
# Anchor window (2026-12-10). Only good epochs within ANCHOR_MAX_SEC of the first epoch after the cuff
# build its anchor. If N_ANCHOR are not collected by then, ANCHOR_MIN_LATE or more build it anyway;
# fewer and the cuff gets no anchor (no v7 value until the next cuff). Before, the buffer waited
# indefinitely, so a cuff at 08:00 with poor signal until 14:00 was tied to 14:00 morphology.
# CIMS replay (52 anchors): median build 24 min, 90th pct 191 min, 6 took > 3 h. 3 h keeps 91% of the
# published slots (1 h kept only 74%) with next-cuff accuracy unchanged and false alerts 20 -> 17.
ANCHOR_MAX_SEC  = int(os.getenv("V7_ANCHOR_MAX_SEC", "10800"))
ANCHOR_MIN_LATE = int(os.getenv("V7_ANCHOR_MIN_LATE", "3"))
# Sample-rate check (2026-12-10). The pleth HR at the assumed rate must agree with the device pulse
# rate (pr=, NISO101 spo2.PR) within RATE_TOL (a 120 Hz packet read as 200 Hz gives 1.67x, the reverse
# 0.60x), and an epoch whose rate differs from the anchor's is not scored. On 2,899 GOOD CIMS epochs
# matched to the device PR (ebp_readings.db, +-90 s) the ratio is 1.01 median, 0.75-1.46 for the middle
# 99%: about 1% of genuine epochs fall outside 0.70-1.45. off = no check.
RATE_CHECK    = os.getenv("V7_RATE_CHECK", "1").strip().lower() not in ("0", "false", "no", "off", "")
RATE_TOL      = (0.70, 1.45)

# gate: these model features all present <=> a notch was found (overridden by manifest "gate_core")
_CORE = ["aix", "ri", "ipa", "dvp_time", "stiffness_idx"]


def _fresh_state():
    return dict(
        anchor_key=None, anchor_ts=None, anchor_f=None, anchor_s=None, anchor_d=None,
        buf=[],                       # good-epoch feature vectors collected for the anchor
        win_key=None, win=[],         # open slot: [sbp, dbp, hb, glu] per good epoch
        win_epochs=0,                 # every epoch seen in the open slot, good or not
        win_first_ts=None,
        run=0, n_windows=0,           # consecutive counted slots; total counted slots
        hot_run=0, alert="", alert_since=None, alert_win=None,
        last_ref_id=None,
        last_ref_ts=None,             # newest cuff seen, anchored or not (forward-only guard)
        last_cuff=None,               # newest cuff seen: dict(sbp, dbp, ts, anchored)
        last_epoch_ts=None, last_value=None, last_value_ts=None,
        hist=[],                      # last TREND_HIST slot medians [sbp, dbp]
        cal_key=None,                 # slot of the last CALIBRATING (cuff-value) publish
        early_done=False,             # the early first value for this cuff has been published
        ema=None,                     # [sbp, dbp] EMA of good per-epoch values since the anchor
        cbuf=[], cbase=None,          # change check: anchor-epoch signals and their baseline
        chg_run=0, chg_dir=0,         # consecutive slots past the change threshold, and their sign
        chg="", chg_since=None,       # latched change check ("up" / "down"), until a new cuff
        cuffs_seen=[],                # systolic of earlier cuffs (mean-reversion opinion)
        azero=[0.0, 0.0],             # pleth change [sbp, dbp] already believed at the newest cuff
        alert_dir=0,                  # +1 / -1: direction of the latched alert
        ps_pre=[], ps_pend=None,      # probe shift: last good epochs [log PI, features, ts]; open candidate
        ps_n=0,                       # confirmed probe shifts since the anchor
        cuff_hist=[],                 # [sbp, dbp] of the patient's cuffs (patient prior)
        anchor_open=None,             # ts of the first epoch after the anchoring cuff (anchor window)
        anchor_fail=False,            # the anchor window closed without enough good epochs
        anchor_fs=None,               # sample rate of the epochs that built the anchor
        model_id=None,                # model + feature version the anchor features belong to
    )


class V7Engine(object):
    def __init__(self, store, model_dir=MODEL_DIR):
        """``store`` must offer get(key)->str|None, setex(key, ttl, str), delete(key)."""
        import joblib
        self._store = store
        self.ok = False
        self.err = ""
        try:
            man = json.load(open(os.path.join(model_dir, "v7_manifest.json")))
            self.version = man.get("version", "v7")
            self._nm = list(man["features"])
            self._cols = [V.NAMES.index(n) for n in self._nm]
            core = man.get("gate_core") or [c for c in _CORE if c in self._nm]
            self._core_idx = [self._nm.index(c) for c in core]
            self.feature_version = man.get("feature_version", "bpv4.0")
            if self.feature_version != getattr(V, "FEATURE_VERSION", "bpv4.0"):
                raise RuntimeError("model %s was trained on %s features but bpv4_features.py is %s"
                                   % (man.get("version"), self.feature_version,
                                      getattr(V, "FEATURE_VERSION", "bpv4.0")))
            self.model_id = "%s|%s|%d" % (man.get("version", "v7"), self.feature_version, len(self._nm))
            med = json.load(open(os.path.join(model_dir, "feature_medians.json")))["medians"]
            self._feat_med = np.asarray([float(med[n]) for n in self._nm], float)
            self._ms = joblib.load(os.path.join(model_dir, "v7_sbp.pkl"))
            self._md = joblib.load(os.path.join(model_dir, "v7_dbp.pkl"))
            self._ss = joblib.load(os.path.join(model_dir, "v7_scaler_sbp.pkl"))
            self._sd = joblib.load(os.path.join(model_dir, "v7_scaler_dbp.pkl"))
            self.ok = True
            print("[V7] engine ready | %s | %s | window %ds | anchor %d epochs | gate beats>=%d corr>=%.2f "
                  "| alert %.0f/%.0f x%d | cap %.0f" % (self.version, model_dir, WINDOW_SEC, N_ANCHOR,
                                                        GATE_BEATS, GATE_CORR, ALERT_SBP, ALERT_DBP,
                                                        ALERT_PERSIST, CAP))
            sys.stdout.flush()
        except Exception as e:
            self.err = "%s: %s" % (type(e).__name__, e)
            raise

    # ------------------------------------------------------------------ state I/O
    @staticmethod
    def _key(adm):
        return "v7:%s" % adm

    def load_state(self, adm):
        s = _fresh_state()
        try:
            raw = self._store.get(self._key(adm))
            if raw:
                if isinstance(raw, bytes):
                    raw = raw.decode()
                s.update(json.loads(raw))
        except Exception as e:
            print("[V7] state load failed for %s: %s: %s" % (adm, type(e).__name__, e))
            sys.stdout.flush()
        if s.get("model_id") != self.model_id and (s.get("anchor_f") is not None or s.get("buf") or s.get("win")):
            # state written by another model / feature version: its anchor features and slot values
            # are meaningless to this model. Keep the cuffs and the latched alert, rebuild the anchor.
            print("[V7] %s state from model %s, engine is %s: anchor rebuilt"
                  % (adm, s.get("model_id"), self.model_id))
            sys.stdout.flush()
            s.update(anchor_f=None, buf=[], anchor_open=None, anchor_fail=False, anchor_fs=None,
                     win=[], win_key=None, win_epochs=0, win_first_ts=None, ema=None, early_done=False,
                     cbuf=[], cbase=None, ps_pre=[], ps_pend=None, run=0, hot_run=0, hist=[])
        s["model_id"] = self.model_id
        return s

    def save_state(self, adm, s):
        try:
            self._store.setex(self._key(adm), STATE_TTL, json.dumps(s))
        except Exception as e:
            print("[V7] state save failed for %s: %s: %s" % (adm, type(e).__name__, e))
            sys.stdout.flush()

    def reset(self, adm):
        try:
            self._store.delete(self._key(adm))
        except Exception:
            pass

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _ref_key(ref_ts, ref_sbp, ref_dbp):
        """Identity of a cuff. Its own timestamp when we have one, else its value."""
        if isinstance(ref_ts, (int, float)) and ref_ts > 0:
            return str(int(ref_ts))
        return "v:%s:%s" % (ref_sbp, ref_dbp)

    def _finalise_window(self, s):
        """Close the open slot. Returns the published window dict, or None if the slot is dropped."""
        vals = [v for v in s["win"] if v and v[0] is not None]
        n_epochs = s["win_epochs"]
        s["win"], s["win_epochs"] = [], 0
        if len(vals) < MIN_EP_WINDOW:
            # DECAY, don't reset (prototype FIX 2): one quiet slot must not undo an established
            # patient. Two consecutive quiet slots still drop them back to LOW confidence.
            s["run"] = max(0, s["run"] - 1)
            s["hot_run"] = 0           # breaching slots must be CONSECUTIVE: a dropped slot breaks the chain
            return None
        raw_s = float(np.median([v[0] for v in vals]))
        raw_d = float(np.median([v[1] for v in vals]))
        sbp, dbp = self._shown(s, raw_s, raw_d)
        hb  = [v[2] for v in vals if isinstance(v[2], (int, float))]
        glu = [v[3] for v in vals if isinstance(v[3], (int, float))]
        s["run"] += 1
        s["n_windows"] += 1
        s["hist"] = (s["hist"] + [[round(sbp, 1), round(dbp, 1)]])[-TREND_HIST:]
        established = s["run"] >= 2
        # the alert reads the RAW slot median (or the unshrunk EMA, ALERT_BASIS), never the shown
        # value: that only carries half of v7's change, so it could never reach the +-15/+-10 breach
        chg_s, chg_d, hot_s, hot_d = self._hot(s, raw_s, raw_d)
        hot = hot_s or hot_d
        s["hot_run"] = s["hot_run"] + 1 if hot else 0
        alert_new = False
        # THE ALERT LATCHES UNTIL A NEW CUFF (prototype behaviour, confirmed on day 5). It needs
        # ALERT_PERSIST consecutive breaching slots from an ESTABLISHED patient, so a one-slot
        # blip never fires.
        if established and s["hot_run"] >= ALERT_PERSIST and not s["alert"]:
            which = []
            if hot_s:
                which.append("SBP")
            if hot_d:
                which.append("DBP")
            s["alert"] = "+".join(which) or "SBP"
            s["alert_dir"] = int(np.sign(chg_s if hot_s else chg_d)) or 1
            s["alert_since"] = time.time()
            s["alert_win"] = s["win_key"]
            alert_new = True
        return dict(
            sbp=round(sbp, 1), dbp=round(dbp, 1), sbp_raw=round(raw_s, 1), dbp_raw=round(raw_d, 1),
            hb=(round(float(np.mean(hb)), 1) if hb else None),
            glucose=(int(round(float(np.mean(glu)))) if glu else None),
            n_good=len(vals), n_epochs=n_epochs,
            key=s["win_key"], start=s["win_key"] * WINDOW_SEC, end=(s["win_key"] + 1) * WINDOW_SEC,
            established=established, hot=hot, hot_sbp=hot_s, hot_dbp=hot_d,
            alert=s["alert"], alert_new=alert_new, run=s["run"],
            alert_dir=(s.get("alert_dir") or None) if s["alert"] else None,
            chg_sbp=round(chg_s, 1), chg_dbp=round(chg_d, 1), last_cuff=s.get("last_cuff"),
            probe_shifts=s.get("ps_n", 0), prior=[round(v, 1) for v in self._prior(s)],
            change=self._change(s, vals),
        )

    @staticmethod
    def _hot(s, raw_s, raw_d):
        """Pleth change since the newest cuff [sbp, dbp] on the alert basis, and whether it breaches
        +-ALERT_SBP / +-ALERT_DBP."""
        e = s.get("ema")
        b_s, b_d = (e[0], e[1]) if (ALERT_BASIS == "ema" and e is not None) else (raw_s, raw_d)
        z = s.get("azero") or [0.0, 0.0]
        chg_s = b_s - s["anchor_s"] - z[0]
        chg_d = b_d - s["anchor_d"] - z[1]
        return chg_s, chg_d, abs(chg_s) >= ALERT_SBP, abs(chg_d) >= ALERT_DBP

    def _change(self, s, vals):
        """Change check on a closed slot (see v7_change). Updates the latch; returns the block that
        goes into the window, or None when the check is off or has no baseline yet."""
        if not C.enabled() or s.get("cbase") is None:
            return None
        z = C.slot_z([v[4] for v in vals if len(v) > 4], s["cbase"])
        sc = C.score(z)
        d = 0 if sc is None or abs(sc) < C.CHG_THRESHOLD else int(np.sign(sc))
        s["chg_run"] = s["chg_run"] + 1 if (d != 0 and d == s["chg_dir"]) else (1 if d != 0 else 0)
        s["chg_dir"] = d
        new = False
        if s["chg_run"] >= C.CHG_PERSIST and not s["chg"]:
            s["chg"], s["chg_since"], new = ("up" if d > 0 else "down"), time.time(), True
            print("[V7] change check RAISED: BP may have gone %s (score %.2f, z %s)"
                  % (s["chg"], sc, [None if v is None else round(v, 2) for v in z]))
            sys.stdout.flush()
        rev = C.reversion(s["anchor_s"], s.get("cuffs_seen", [])[:-1])
        return dict(suspected=bool(s["chg"]), direction=s["chg"] or None, new=new,
                    score=(None if sc is None else round(sc, 2)),
                    z=dict(zip(C.SIGNALS, [None if v is None else round(v, 2) for v in z])),
                    reversion={1: "up", -1: "down"}.get(rev), mode=C.MODE)

    @staticmethod
    def _prior(s):
        """Patient-prior pull [sbp, dbp] on the displayed level (see PATIENT_PRIOR); [0, 0] when off."""
        h = s.get("cuff_hist") or []
        if PATIENT_PRIOR <= 0 or len(h) < 2 or s.get("anchor_s") is None:
            return [0.0, 0.0]
        a_s, a_d = s["anchor_s"], s["anchor_d"]
        p_s = float(np.clip(PATIENT_PRIOR * (np.mean([x[0] for x in h]) - a_s), -PRIOR_CAP, PRIOR_CAP))
        p_d = float(np.clip(PATIENT_PRIOR * (np.mean([x[1] for x in h]) - a_d), -PRIOR_CAP, PRIOR_CAP))
        if (a_s >= 140 and p_s < 0) or (a_s <= 90 and p_s > 0):
            return [0.0, 0.0]          # never make a high reading look lower, or a low one higher
        return [p_s, p_d]

    @staticmethod
    def _shown(s, raw_s, raw_d):
        """The value to publish: anchor + patient prior + SHRINK * (EMA - anchor) when smoothing is on
        and the EMA has seen a GOOD epoch, else the raw slot median + patient prior."""
        e = s.get("ema")
        p = V7Engine._prior(s)
        if SMOOTH and e is not None:
            return (s["anchor_s"] + p[0] + SMOOTH_SHRINK * (e[0] - s["anchor_s"]),
                    s["anchor_d"] + p[1] + SMOOTH_SHRINK * (e[1] - s["anchor_d"]))
        return raw_s + p[0], raw_d + p[1]

    @staticmethod
    def trend(s):
        """Same shape as the legacy engine's trend block, computed over the last slots."""
        arr = [h[0] for h in s.get("hist", [])]
        n = len(arr)
        if n < 3:
            return {"trend": "Stable ->", "slope": 0.0, "readings": n}
        slope = float(np.polyfit(np.arange(n), np.asarray(arr, float), 1)[0])
        label = "Rising ^" if slope > 1.0 else ("Falling v" if slope < -1.0 else "Stable ->")
        return {"trend": label, "slope": round(slope, 2), "readings": n}

    # ------------------------------------------------------------------ main entry
    def score_epoch(self, adm, samples, fs, ts, ref_sbp, ref_dbp, ref_ts, extras=None, pr=None):
        """One pleth epoch. Loads, updates and saves this admission's state.

        Returns a dict:
            quality      SHORT | FLAT | NO_FEATURES | POOR | FAIR | GOOD
            good         bool — this epoch entered the window / anchor
            state        no reference | calibrating | accumulating | 15 min average | flat signal | poor signal
            epoch_value  (sbp, dbp) raw per-epoch estimate, or None. LOG ONLY, never publish.
            window       closed-slot dict (see _finalise_window) or None
            anchor       dict(sbp, dbp, key, ts) or None
            calibrating  "k/N" while the anchor is being built
            cal          dict(sbp, dbp, key, start, end) when the cuff value should be published
                         as CALIBRATING for this slot, else None (see CAL_PUBLISH)
            alert        latched alert string ("" if none)
            trend        legacy-shaped trend block

        pr (optional) is the device pulse rate for this packet; it drives the sample-rate check.
        """
        s = self.load_state(adm)
        out = dict(quality="", good=False, state="", epoch_value=None, window=None,
                   n_beats=None, template_corr=None, anchor=None, calibrating="", cal=None,
                   alert=s["alert"], trend=self.trend(s), run=s["run"])
        hb, glu = (extras or (None, None))[:2] if extras else (None, None)

        # ---- reference bookkeeping (prototype FIX 5 / FIX 7b) ------------------------------
        have_ref = isinstance(ref_sbp, (int, float)) and ref_sbp > 0
        new_ts = ref_ts if (isinstance(ref_ts, (int, float)) and ref_ts > 0) else None
        # forward-only: compare with the newest cuff SEEN, not only the anchor - a cuff held
        # inside the re-anchor range is newer than the anchor, and an older replay must not
        # slip in between and become the anchor
        newest = max([x for x in (s["anchor_ts"], s.get("last_ref_ts")) if x is not None], default=None)
        stale = (have_ref and new_ts is not None and newest is not None and new_ts < newest)
        if stale:
            print("[V7] stale reference REJECTED for %s: %s/%s @%d older than the newest cuff @%d "
                  "(anchor %s/%s)" % (adm, ref_sbp, ref_dbp, new_ts, newest, s["anchor_s"], s["anchor_d"]))
            sys.stdout.flush()
        if have_ref and not stale:
            rid = self._ref_key(new_ts, ref_sbp, ref_dbp)
            if rid != s["last_ref_id"] and rid != s["anchor_key"]:
                # a genuinely NEW cuff (even an identical repeat): it retires the alert either way
                s["alert"], s["alert_since"], s["alert_win"] = "", None, None
                s["last_ref_id"] = rid
                if new_ts is not None:
                    s["last_ref_ts"] = new_ts
                d_s = float(ref_sbp) - s["anchor_s"] if s["anchor_s"] is not None else None
                d_d = float(ref_dbp or 0) - s["anchor_d"] if s["anchor_d"] is not None else None
                # a cuff always anchors when there is no usable anchor (none yet, or the last one's
                # window closed without enough good epochs); otherwise only beyond the range
                outside = (s["anchor_key"] is None or s.get("anchor_fail")
                           or abs(d_s) >= REANCHOR_SBP or abs(d_d) >= REANCHOR_DBP)
                s["last_cuff"] = dict(sbp=float(ref_sbp), dbp=float(ref_dbp or 0), ts=new_ts,
                                      anchored=bool(outside))
                # any new cuff answers "take a cuff": the change check is retired and restarts
                s["cuffs_seen"] = (s.get("cuffs_seen", []) + [float(ref_sbp)])[-20:]
                s["cuff_hist"] = (s.get("cuff_hist", []) + [[float(ref_sbp), float(ref_dbp or 0)]])[-20:]
                s["chg"], s["chg_since"], s["chg_run"], s["chg_dir"] = "", None, 0, 0
                if outside:
                    # first cuff, or outside the range: rebuild the model anchor from scratch and
                    # drop the open slot - it belonged to the old anchor (prototype FIX 3)
                    s.update(anchor_key=rid, anchor_ts=new_ts,
                             anchor_s=float(ref_sbp), anchor_d=float(ref_dbp or 0),
                             anchor_f=None, buf=[], run=0, hot_run=0,
                             win=[], win_key=None, win_epochs=0, win_first_ts=None,
                             last_value=None, hist=[], cal_key=None, early_done=False,
                             ema=None, cbuf=[], cbase=None, azero=[0.0, 0.0], alert_dir=0,
                             ps_pre=[], ps_pend=None, ps_n=0,
                             anchor_open=None, anchor_fail=False, anchor_fs=None)
                    print("[V7] new anchor cuff for %s: %s/%s (ref id %s)" % (adm, ref_sbp, ref_dbp, rid))
                else:
                    # inside the range: keep the anchor, its baseline, the open slot and the run;
                    # restart the breach count so a retired alert needs 2 fresh breaching slots, and
                    # measure the alert from this cuff on (ALERT_REZERO)
                    s["hot_run"], s["alert_dir"] = 0, 0
                    e = s.get("ema")
                    s["azero"] = ([e[0] - s["anchor_s"], e[1] - s["anchor_d"]]
                                  if (ALERT_REZERO and e is not None) else [0.0, 0.0])
                    print("[V7] cuff %s/%s for %s within +-%g/+-%g of anchor %s/%s (%+.0f/%+.0f) - "
                          "anchor KEPT, alert retired" % (ref_sbp, ref_dbp, adm, REANCHOR_SBP, REANCHOR_DBP,
                                                          s["anchor_s"], s["anchor_d"], d_s, d_d))
                sys.stdout.flush()
        out["alert"] = s["alert"]
        if s["anchor_key"] is not None:
            out["anchor"] = dict(sbp=s["anchor_s"], dbp=s["anchor_d"], key=s["anchor_key"], ts=s["anchor_ts"],
                                 last_cuff=s.get("last_cuff"))

        # ---- a long silence discards the open slot instead of publishing it late ----------
        if s["last_epoch_ts"] is not None and ts - s["last_epoch_ts"] >= STALE_SEC and s["win_key"] is not None:
            print("[V7] %s silent for %ds: open slot discarded" % (adm, int(ts - s["last_epoch_ts"])))
            sys.stdout.flush()
            s["win"], s["win_key"], s["win_epochs"], s["win_first_ts"] = [], None, 0, None
            s["run"] = max(0, s["run"] - 1)
            s["hot_run"] = 0
        # (last_epoch_ts is updated below, only by epochs that produce features: flat / featureless
        # packets used to refresh it, so a silence of hours never discarded the open slot)

        # ---- stage A: flat / short ---------------------------------------------------------
        x = np.asarray([v for v in (samples or [])
                        if isinstance(v, (int, float, np.integer, np.floating))], float)
        if len(x) < MIN_SAMPLES or float(np.std(x)) < 1e-6:
            out["quality"] = "FLAT" if len(x) >= MIN_SAMPLES else "SHORT"
            out["state"] = "flat signal"
            return self._finish(adm, s, out, ts)

        # ---- stage B: morphology gate ------------------------------------------------------
        f, q = V.features_from_epoch(x, fs_in=float(fs or 200.0))
        if f is None:
            out["quality"], out["state"] = "NO_FEATURES", "flat signal"
            return self._finish(adm, s, out, ts)
        s["last_epoch_ts"] = ts
        if RATE_CHECK:
            bad = None
            hr = float(f[V.NAMES.index("hr")])
            try:
                prv = float(pr) if pr is not None else None
            except (TypeError, ValueError):
                prv = None
            if prv is not None and 30 <= prv <= 220 and np.isfinite(hr):
                r = hr / prv
                if not (RATE_TOL[0] <= r <= RATE_TOL[1]):
                    bad = "pleth HR %.0f vs device PR %.0f at %s Hz" % (hr, prv, fs)
            if bad is None and s.get("anchor_fs") is not None and float(fs or 200.0) != s["anchor_fs"]:
                bad = "epoch at %s Hz, anchor built at %s Hz" % (fs, s["anchor_fs"])
            if bad:
                print("[V7] %s epoch not scored: %s" % (adm, bad))
                sys.stdout.flush()
                out["quality"], out["state"], out["rate_mismatch"] = "RATE_MISMATCH", "poor signal", bad
                return self._finish(adm, s, out, ts)
        fv = np.asarray(f, float)[self._cols]
        nb, tc = float(q[0]), float(q[1])
        notch = not bool(np.isnan(fv[self._core_idx]).any())
        good = (nb >= GATE_BEATS) and (tc >= GATE_CORR) and notch
        out["quality"] = "GOOD" if good else ("FAIR" if (nb >= 6 and tc >= 0.80) else "POOR")
        out["n_beats"], out["template_corr"], out["good"] = nb, round(tc, 3), good
        fvi = np.where(np.isnan(fv), self._feat_med, fv)

        if s["anchor_key"] is None:
            out["state"] = "no reference"
            return self._finish(adm, s, out, ts)

        if s["anchor_f"] is None:
            if s.get("anchor_fail"):
                out["state"] = "no anchor"
                return self._finish(adm, s, out, ts)
            if s.get("anchor_open") is None:
                s["anchor_open"] = ts
            late = ts - s["anchor_open"] > ANCHOR_MAX_SEC
            if good and not late:
                self._ps_note(s, fvi, q, ts)
                s["buf"].append([float(v) for v in fvi])
                s.setdefault("cbuf", []).append(C.pick(f, V.NAMES))
                s["anchor_fs"] = float(fs or 200.0)
            if len(s["buf"]) >= N_ANCHOR or (late and len(s["buf"]) >= ANCHOR_MIN_LATE):
                n_b = len(s["buf"])
                s["anchor_f"] = [float(v) for v in np.median(np.asarray(s["buf"], float), 0)]
                s["buf"] = []
                s["cbase"], s["cbuf"] = C.baseline(s["cbuf"]), []
                print("[V7] anchor built for %s from %d good epochs" % (adm, n_b))
                sys.stdout.flush()
                if late:
                    out["state"] = "calibrating"      # this (late) epoch is not scored; the next one is
                    return self._finish(adm, s, out, ts)
            elif late:
                print("[V7] %s: only %d good epochs in the %d s after the cuff - no anchor until the next cuff"
                      % (adm, len(s["buf"]), ANCHOR_MAX_SEC))
                s["anchor_fail"], s["buf"], s["cbuf"] = True, [], []
                sys.stdout.flush()
                out["state"] = "no anchor"
                return self._finish(adm, s, out, ts)
            out["state"] = "calibrating"
            out["calibrating"] = "%d/%d" % (len(s["buf"]), N_ANCHOR) if s["anchor_f"] is None else "%d/%d" % (N_ANCHOR, N_ANCHOR)
            self._maybe_cal(s, out, ts)
            return self._finish(adm, s, out, ts)

        # ---- probe shift: a held jump in perfusion index moves the feature anchor ------------
        held = False
        if good and PROBE_SHIFT in ("shadow", "on"):
            ev = self._probe_shift(s, fvi, q, ts)
            out["probe_shift"] = ev
            held = (ev == "pending" and PROBE_SHIFT == "on")

        # ---- score against the anchor -------------------------------------------------------
        dd = fvi - np.asarray(s["anchor_f"], float)
        d_s = float(np.clip(self._ms.predict(self._ss.transform([dd]))[0], -CAP, CAP))
        d_d = float(np.clip(self._md.predict(self._sd.transform([dd]))[0], -CAP, CAP))
        sbp, dbp = s["anchor_s"] + d_s, s["anchor_d"] + d_d
        out["epoch_value"] = (round(sbp, 1), round(dbp, 1))
        s["last_value"], s["last_value_ts"] = [round(sbp, 1), round(dbp, 1)], ts

        # ---- wall-clock 15-minute slot -----------------------------------------------------
        key = int(ts) // WINDOW_SEC
        if s["win_key"] is None:
            s["win_key"], s["win_first_ts"] = key, ts
        elif key != s["win_key"]:
            gap = key - s["win_key"]
            out["window"] = self._finalise_window(s)
            s["win_key"], s["win_first_ts"] = key, ts
            if gap > 1:
                # wall-clock slots with no scored epoch at all count as quiet slots
                s["hot_run"] = 0
                s["run"] = max(0, s["run"] - (gap - 1))
        s["win_epochs"] += 1
        if good and not held:
            # unrounded, so the slot median is bit-identical to the dashboard runtime's
            s["win"].append([sbp, dbp, hb, glu, C.pick(f, V.NAMES)])
            e = s.get("ema")
            s["ema"] = ([sbp, dbp] if e is None else
                        [e[0] + SMOOTH_ALPHA * (sbp - e[0]), e[1] + SMOOTH_ALPHA * (dbp - e[1])])
        if out["window"] is None:
            out["window"] = self._maybe_early(s)
        out["alert"] = s["alert"]
        out["trend"] = self.trend(s)
        out["run"] = s["run"]
        if out["window"] is None:
            self._maybe_cal(s, out, ts)
        if out["quality"] == "POOR":
            out["state"] = "poor signal"
        elif s["run"] >= 2:
            out["state"] = "15 min average"
        else:
            out["state"] = "accumulating"
        return self._finish(adm, s, out, ts)

    @staticmethod
    def _lpi(q):
        try:
            pi = float(q[2])
        except Exception:
            return None
        return float(np.log(pi)) if np.isfinite(pi) and pi > 0 else None

    def _ps_note(self, s, fvi, q, ts):
        """Add a good epoch to the probe-shift history (used while the anchor is being built)."""
        lpi = self._lpi(q)
        if lpi is not None:
            s["ps_pre"] = (s.get("ps_pre", []) + [[lpi, [float(v) for v in fvi], ts]])[-PS_PRE:]

    def _probe_shift(self, s, fvi, q, ts):
        """One good scored epoch through the probe-shift detector. Returns None, "pending" (this
        epoch opens or continues a candidate step), "confirmed" (the step held: in "on" mode the
        anchor features were shifted by it) or "transient" (the jump did not hold)."""
        lpi = self._lpi(q)
        if lpi is None:
            return None
        pre = s.get("ps_pre") or []
        if pre and ts - pre[-1][2] > PS_GAP:
            pre, s["ps_pend"] = [], None          # long silence: start the history again
        row = [lpi, [float(v) for v in fvi], ts]
        pend = s.get("ps_pend")
        if pend:
            pend["post"].append(row)
            if len(pend["post"]) < PS_POST:
                return "pending"
            s["ps_pend"] = None
            post = pend["post"]
            jump = float(np.median([p[0] for p in post])) - pend["pre_pi"]
            if np.sign(jump) == pend["dir"] and abs(jump) >= PROBE_SHIFT_T:
                step = np.median(np.asarray([p[1] for p in post], float), 0) - np.asarray(pend["pre_f"], float)
                if PROBE_SHIFT == "on":
                    s["anchor_f"] = [float(v) for v in np.asarray(s["anchor_f"], float) + step]
                s["ps_n"] = s.get("ps_n", 0) + 1
                s["ps_pre"] = post[-PS_PRE:]
                print("[V7] probe shift %s: log PI %+.2f held over %d epochs (%s)"
                      % ("CORRECTED" if PROBE_SHIFT == "on" else "seen", jump, PS_POST, PROBE_SHIFT))
                sys.stdout.flush()
                return "confirmed"
            s["ps_pre"] = (pre + post)[-PS_PRE:]
            return "transient"
        if len(pre) >= PS_PRE:
            pre_pi = float(np.median([p[0] for p in pre]))
            if abs(lpi - pre_pi) >= PROBE_SHIFT_T:
                s["ps_pend"] = dict(pre_pi=pre_pi, dir=int(np.sign(lpi - pre_pi)), post=[row],
                                    pre_f=[float(v) for v in np.median(np.asarray([p[1] for p in pre], float), 0)])
                return "pending"
        s["ps_pre"] = (pre + [row])[-PS_PRE:]
        return None

    @staticmethod
    def _maybe_early(s):
        """The first value after a cuff, from the open slot so far. Only while nothing has been
        published for this cuff (hist empty), once per cuff, and only with MIN_EP_WINDOW good
        epochs. Reads the slot without closing it and leaves run / hot_run / alert / hist alone,
        so the 15-min schedule and the alert rule are exactly as before."""
        if not EARLY_FIRST or s.get("early_done") or s["hist"] or s["anchor_f"] is None:
            return None
        vals = [v for v in s["win"] if v and v[0] is not None]
        if len(vals) < MIN_EP_WINDOW:
            return None
        s["early_done"] = True
        raw_s = float(np.median([v[0] for v in vals]))
        raw_d = float(np.median([v[1] for v in vals]))
        sbp, dbp = V7Engine._shown(s, raw_s, raw_d)
        hb  = [v[2] for v in vals if isinstance(v[2], (int, float))]
        glu = [v[3] for v in vals if isinstance(v[3], (int, float))]
        chg_s, chg_d, hot_s, hot_d = V7Engine._hot(s, raw_s, raw_d)
        return dict(
            sbp=round(sbp, 1), dbp=round(dbp, 1), sbp_raw=round(raw_s, 1), dbp_raw=round(raw_d, 1),
            hb=(round(float(np.mean(hb)), 1) if hb else None),
            glucose=(int(round(float(np.mean(glu)))) if glu else None),
            n_good=len(vals), n_epochs=s["win_epochs"],
            key=s["win_key"], start=s["win_key"] * WINDOW_SEC, end=(s["win_key"] + 1) * WINDOW_SEC,
            established=False, hot=hot_s or hot_d, hot_sbp=hot_s, hot_dbp=hot_d,
            alert=s["alert"], alert_new=False, run=s["run"], early=True,
            alert_dir=(s.get("alert_dir") or None) if s["alert"] else None,
            chg_sbp=round(chg_s, 1), chg_dbp=round(chg_d, 1), last_cuff=s.get("last_cuff"),
        )

    @staticmethod
    def _maybe_cal(s, out, ts):
        """Hand back the cuff as this slot's CALIBRATING value: only while no 15-min value has been
        published since the cuff (hist is cleared by a new cuff), at most once per wall-clock slot.
        It is the measured cuff, not a model output, so it carries no accuracy risk."""
        if not CAL_PUBLISH or s["anchor_key"] is None or s["hist"]:
            return
        key = int(ts) // WINDOW_SEC
        if key == s.get("cal_key"):
            return
        s["cal_key"] = key
        out["cal"] = dict(sbp=s["anchor_s"], dbp=s["anchor_d"], key=key,
                          start=key * WINDOW_SEC, end=(key + 1) * WINDOW_SEC)

    def _finish(self, adm, s, out, ts):
        out["open_window"] = dict(key=s["win_key"], n_good=len(s["win"]), n_epochs=s["win_epochs"],
                                  since=s["win_first_ts"])
        self.save_state(adm, s)
        return out
