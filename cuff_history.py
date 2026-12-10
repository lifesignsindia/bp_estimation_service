"""Cuff-history alert: "BP likely to change - take a manual cuff".

When a cuff arrives, the patient's cuff history alone (no pleth) predicts whether the NEXT cuff will
differ by >= 15 systolic or >= 10 diastolic. If the probability passes the frozen threshold, an alert
asks for a new cuff; that cuff confirms or retires it. Trained on hourly NISO206/NISO204 hospital cuffs,
validated on NISO101 patients - see test_pipeline/CUFF_HISTORY_PREREG.md and docs/V7_PIPELINE.md.

    m = CuffHistoryModel()                      # loads models/cuff_history/
    r = m.predict([(ts, sbp, dbp), ...])        # history, oldest first, the NEW cuff last
    r -> dict(p_move, alert, direction "up"/"down", pred_sbp, pred_dbp, threshold) or None

CUFF_HISTORY_ALERT = off | shadow (computed + logged, not shown) | on (default; shown as alert RECHECK_CUFF)
"""
import os
import json

import numpy as np

_HERE = os.path.dirname(os.path.abspath(__file__))
MODEL_DIR = os.getenv("CUFF_HISTORY_MODEL_DIR", os.path.join(_HERE, "models", "cuff_history"))
MODE = os.getenv("CUFF_HISTORY_ALERT", "on").strip().lower()       # ON: passed P1 + P2 of the prereg
MAX_HIST = 1000          # "all earlier readings" (hourly cuffs for 40 days); training uses the same cap

FEATURES = ["sbp", "dbp", "pp", "d_prev_s", "d_prev_d", "min_since_prev", "mean_prev_s", "mean_prev_d",
            "sd_prev_s", "dev_s", "dev_d", "n_prev"]


def features(hist):
    """hist: [(ts_seconds, sbp, dbp), ...] oldest first, the cuff being judged LAST. Uses nothing after it."""
    ts, s, d = hist[-1]
    prev = hist[:-1]
    if prev:
        pt, ps, pd_ = prev[-1]
        S = np.array([p[1] for p in prev], float); D = np.array([p[2] for p in prev], float)
        d_ps, d_pd, mins = s - ps, d - pd_, (ts - pt) / 60.0
        ms, md, sd = float(S.mean()), float(D.mean()), (float(S.std()) if len(S) > 1 else np.nan)
        dev_s, dev_d = s - ms, d - md
    else:
        d_ps = d_pd = mins = ms = md = sd = dev_s = dev_d = np.nan
    return [float(s), float(d), float(s - d), d_ps, d_pd, mins, ms, md, sd, dev_s, dev_d, float(len(prev))]


def enabled():
    return MODE in ("shadow", "on")


class CuffHistoryModel(object):
    def __init__(self, model_dir=MODEL_DIR):
        import joblib
        man = json.load(open(os.path.join(model_dir, "manifest.json")))
        if man["features"] != FEATURES:
            raise RuntimeError("cuff-history model features %s != code %s" % (man["features"], FEATURES))
        self.threshold = float(man["threshold"])
        self.version = man.get("version", "?")
        self._clf = joblib.load(os.path.join(model_dir, "move_clf.pkl"))
        self._rs = joblib.load(os.path.join(model_dir, "dsbp_reg.pkl"))
        self._rd = joblib.load(os.path.join(model_dir, "ddbp_reg.pkl"))

    def predict(self, hist):
        if not hist:
            return None
        x = np.asarray([features(hist[-MAX_HIST:])], float)
        p = float(self._clf.predict_proba(x)[0, 1])
        ds, dd = float(self._rs.predict(x)[0]), float(self._rd.predict(x)[0])
        s, d = hist[-1][1], hist[-1][2]
        sign = np.sign(ds) if abs(ds) >= abs(dd) * 1.5 else np.sign(dd)
        return dict(p_move=round(p, 3), alert=bool(p >= self.threshold), threshold=self.threshold,
                    direction="up" if sign > 0 else "down", pred_sbp=int(round(s + ds)), pred_dbp=int(round(d + dd)))
