"""Offline scorecard of the v7 engine on the real NISO101 captures. No Kafka, no Redis, no Docker.

    python test_pipeline/replay_eval_v7.py                       # current engine settings
    python test_pipeline/replay_eval_v7.py --set SMOOTH=0        # override v7_engine globals

Every capture line carries the waveform AND the cuff that was live at that moment (ref_sbp/ref_dbp).
Per admission, in time order, each de-duplicated epoch goes through V7Engine.score_epoch with the
live cuff, as process_vitals hands it over. Features are cached on disk (--cache) because they do
not depend on any engine setting.

Scored against the NEXT cuff (the v7 acceptance rule) and split by whether BP really moved
(next cuff >= 15 systolic or >= 10 diastolic from the cuff in use):
  slots        every published value (early first value included): SBP +-15, DBP +-10, both, MAP +-10
  last         the last value before the next cuff
  swings       consecutive published values of one cuff interval that jump >= 15 sys or >= 10 dia
  alerts       episodes raised; CONFIRMED when the next cuff moved >= 15/10 from the cuff in use at
               the time of the alert in the alert's direction; FALSE when it did not; open when
               there is no next cuff. Also: share of published slots that carried an alert.
HOLD (the newest cuff carried forward) is scored on the same slots.

The capture only shows a cuff when the live reference CHANGES, so a repeated identical cuff is
invisible and the first cuff of each capture is approximate.

PROBE-SHIFT PASS MARK - written and committed BEFORE the first V7_PROBE_SHIFT=on run (2026-12-10).
Baseline = this branch with PROBE_SHIFT=shadow (identical display / alerts to "off").
    P1  stable intervals, all slots, SBP+-15 AND DBP+-10: +3 points or more
    P2  false alert episodes: down by 25% or more
    G1  real moves, all slots, SBP+-15: not worse by more than 3 points; confirmed alerts not fewer by more than 1
    G2  epochs held out while a step is judged: <= 5% of good scored epochs
    C1  random control (--ps-random: the same number of corrections at random epochs, 5 seeds):
        the detector beats the control mean on P1 by >= 2 points
    PASS = all five. Otherwise the detector ships in SHADOW only (logged, nothing corrected).
The threshold (PROBE_SHIFT_T = 1.13) was set from the jump distribution alone, without BP.
"""
import os
import sys
import glob
import gzip
import json
import pickle
import argparse
import collections

import numpy as np

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _REPO)
import v7_engine as E                  # noqa: E402

FS = 200.0


class DictStore(object):
    def __init__(self):
        self.d = {}

    def get(self, k):
        return self.d.get(k)

    def setex(self, k, ttl, v):
        self.d[k] = v

    def delete(self, k):
        self.d.pop(k, None)


def load_patients(pattern):
    """{adm: [row, ...]} de-duplicated on (adm, epochTime), NISO101 only, time-ordered."""
    pats, seen = collections.defaultdict(list), set()
    for path in sorted(glob.glob(os.path.join(_REPO, pattern), recursive=True)):
        op = gzip.open if path.endswith(".gz") else open
        with op(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                if r.get("deviceName") not in (None, "NISO101"):
                    continue
                t, adm = r.get("epochTime"), r.get("admissionId")
                if not adm or not isinstance(t, (int, float)) or t <= 0:
                    continue
                t = t / 1000.0 if t > 1e11 else float(t)
                if (adm, t) in seen:
                    continue
                s = (r.get("pleth") or {}).get("rawData") or (r.get("pleth") or {}).get("plethWave") or []
                if len(s) < 1200:
                    continue
                seen.add((adm, t))
                ref = (r.get("ref_sbp"), r.get("ref_dbp"))
                pats[adm].append(dict(ts=t, pleth=s, ref=ref if ref[0] else None))
    for adm in pats:
        pats[adm].sort(key=lambda r: r["ts"])
    return dict(pats)


def cuffs_of(rows):
    """[(ts, (sbp, dbp))] every time the live cuff changes; ts = 1 s before the first epoch seeing it."""
    out, last = [], None
    for r in rows:
        if r["ref"] and r["ref"] != last:
            out.append((r["ts"] - 1, (float(r["ref"][0]), float(r["ref"][1] or 0))))
            last = r["ref"]
    return out


# ---- feature cache (features do not depend on any engine setting) -------------------------------
_CACHE, _CUR, _REAL = {}, [None], E.V.features_from_epoch


def _cached(x, fs_in=200.0):
    k = _CUR[0]
    if k not in _CACHE:
        _CACHE[k] = _REAL(x, fs_in=fs_in)
    return _CACHE[k]


E.V.features_from_epoch = _cached


PS_EVENTS = collections.Counter()


def replay(eng, adm, rows, cuffs):
    eng.reset(adm)
    pubs, ci = [], -1
    for r in rows:
        while ci + 1 < len(cuffs) and cuffs[ci + 1][0] <= r["ts"]:
            ci += 1
        ref_s = ref_d = ref_ts = None
        if ci >= 0:
            ref_ts, (ref_s, ref_d) = cuffs[ci]
        _CUR[0] = (adm, r["ts"])
        res = eng.score_epoch(adm, r["pleth"], fs=FS, ts=r["ts"], ref_sbp=ref_s, ref_dbp=ref_d, ref_ts=ref_ts)
        if res.get("good"):
            PS_EVENTS["good"] += 1
        PS_EVENTS[res.get("probe_shift") or "none"] += 1
        w = res["window"]
        if w is not None and ci >= 0:
            pubs.append(dict(ts=r["ts"], sbp=w["sbp"], dbp=w["dbp"], sbp_raw=w["sbp_raw"], dbp_raw=w["dbp_raw"],
                             alert=w["alert"], alert_new=w["alert_new"], cuff_i=ci,
                             alert_dir=w.get("alert_dir"), probe_shift=w.get("probe_shift")))
    return pubs


def _mv(a, b):
    """Real move between two cuffs (>=15 sys or >=10 dia) and its systolic sign."""
    real = abs(b[0] - a[0]) >= 15 or abs(b[1] - a[1]) >= 10
    return real, int(np.sign(b[0] - a[0])) if abs(b[0] - a[0]) >= 15 else int(np.sign(b[1] - a[1]))


def score(pats, min_cuffs=1):
    eng = E.V7Engine(DictStore(), model_dir=E.MODEL_DIR)
    c = collections.Counter()
    alert_vs = []                      # (|shown-next|, |raw-next|) on alert slots
    for adm, rows in pats.items():
        cuffs = cuffs_of(rows)
        if len(cuffs) < min_cuffs:
            continue
        pubs = replay(eng, adm, rows, cuffs)
        for i, (ct, cv) in enumerate(cuffs):
            nxt = cuffs[i + 1] if i + 1 < len(cuffs) else None
            mine = [p for p in pubs if p["cuff_i"] == i]
            for a, b in zip(mine, mine[1:]):
                c["swing_n"] += 1
                c["swing"] += abs(b["sbp"] - a["sbp"]) >= 15 or abs(b["dbp"] - a["dbp"]) >= 10
            c["slots_alert"] += sum(bool(p["alert"]) for p in mine)
            c["slots_total"] += len(mine)
            # alert episodes raised inside this cuff interval
            for p in mine:
                if not p["alert_new"]:
                    continue
                c["al_n"] += 1
                if nxt is None:
                    c["al_open"] += 1
                    continue
                real, sgn = _mv(cv, nxt[1])
                d = p.get("alert_dir")
                if d is None:
                    d = int(np.sign((p["sbp_raw"] - cv[0]) if abs(p["sbp_raw"] - cv[0]) >= 15
                                    else (p["dbp_raw"] - cv[1])))
                c["al_conf" if (real and sgn == d) else "al_false"] += 1
            if nxt is None:
                continue
            nv = nxt[1]
            real, _ = _mv(cv, nv)
            grp = "mv" if real else "st"
            c["iv_" + grp] += 1
            if mine and any(p["alert"] for p in mine):
                c["iv_alerted_" + grp] += 1
            for p in mine:
                for tag, s, d in (("v7", p["sbp"], p["dbp"]), ("hold", cv[0], cv[1])):
                    c["%s_n_%s" % (tag, grp)] += 1
                    ok_s, ok_d = abs(s - nv[0]) <= 15, abs(d - nv[1]) <= 10
                    c["%s_s_%s" % (tag, grp)] += ok_s
                    c["%s_b_%s" % (tag, grp)] += ok_s and ok_d
                    c["%s_m_%s" % (tag, grp)] += abs((s + 2 * d) / 3 - (nv[0] + 2 * nv[1]) / 3) <= 10
                if p["alert"]:
                    alert_vs.append((abs(p["sbp"] - nv[0]), abs(p["sbp_raw"] - nv[0])))
            if mine:
                p = mine[-1]
                c["last_n_" + grp] += 1
                c["last_s_" + grp] += abs(p["sbp"] - nv[0]) <= 15
                c["last_b_" + grp] += abs(p["sbp"] - nv[0]) <= 15 and abs(p["dbp"] - nv[1]) <= 10
                c["lasthold_b_" + grp] += abs(cv[0] - nv[0]) <= 15 and abs(cv[1] - nv[1]) <= 10
    c["alert_vs"] = alert_vs
    return c


def pct(a, b):
    return "%4d/%-4d %5.1f%%" % (a, b, 100.0 * a / b) if b else "   0/0          "


def report(c, label=""):
    out = ["== %s" % label]
    for grp, name in (("st", "stable"), ("mv", "real move")):
        n = c["v7_n_" + grp]
        out.append("  slots %-9s SBP+-15 %s (hold %s) | both %s (hold %s) | MAP+-10 %s (hold %s)" % (
            name, pct(c["v7_s_" + grp], n), pct(c["hold_s_" + grp], n), pct(c["v7_b_" + grp], n),
            pct(c["hold_b_" + grp], n), pct(c["v7_m_" + grp], n), pct(c["hold_m_" + grp], n)))
        out.append("  last  %-9s SBP+-15 %s | both %s (hold both %s)" % (
            name, pct(c["last_s_" + grp], c["last_n_" + grp]), pct(c["last_b_" + grp], c["last_n_" + grp]),
            pct(c["lasthold_b_" + grp], c["last_n_" + grp])))
    n_all = c["v7_n_st"] + c["v7_n_mv"]
    out.append("  slots all       both %s (hold %s)" % (pct(c["v7_b_st"] + c["v7_b_mv"], n_all),
                                                       pct(c["hold_b_st"] + c["hold_b_mv"], n_all)))
    out.append("  swings >=15/10  %s" % pct(c["swing"], c["swing_n"]))
    out.append("  alerts: %d episodes | confirmed %d | false %d | open %d | slots carrying an alert %s" % (
        c["al_n"], c["al_conf"], c["al_false"], c["al_open"], pct(c["slots_alert"], c["slots_total"])))
    out.append("          intervals with an alert: real moves %s | stable %s" % (
        pct(c["iv_alerted_mv"], c["iv_mv"]), pct(c["iv_alerted_st"], c["iv_st"])))
    av = np.asarray(c["alert_vs"], float)
    if len(av):
        out.append("          on alert slots: shown within 15 of next cuff %s, raw within 15 %s" % (
            pct(int((av[:, 0] <= 15).sum()), len(av)), pct(int((av[:, 1] <= 15).sum()), len(av))))
    return "\n".join(out)


def random_probe_shift(p, seed):
    """Control: open a 'probe shift' at random good epochs with probability p and always confirm it
    PS_POST epochs later, applying exactly the same anchor correction as the detector."""
    rng = np.random.RandomState(seed)

    def _rand(self, s, fvi, q, ts):
        pre = s.get("ps_pre") or []
        row = [0.0, [float(v) for v in fvi], ts]
        pend = s.get("ps_pend")
        if pend:
            pend["post"].append(row)
            if len(pend["post"]) < E.PS_POST:
                return "pending"
            s["ps_pend"] = None
            step = np.median(np.asarray([x[1] for x in pend["post"]], float), 0) - np.asarray(pend["pre_f"], float)
            s["anchor_f"] = [float(v) for v in np.asarray(s["anchor_f"], float) + step]
            s["ps_n"] = s.get("ps_n", 0) + 1
            s["ps_pre"] = pend["post"][-E.PS_PRE:]
            return "confirmed"
        if len(pre) >= E.PS_PRE and rng.rand() < p:
            s["ps_pend"] = dict(pre_pi=0.0, dir=1, post=[row],
                                pre_f=[float(v) for v in np.median(np.asarray([x[1] for x in pre], float), 0)])
            return "pending"
        s["ps_pre"] = (pre + [row])[-E.PS_PRE:]
        return None
    E.V7Engine._probe_shift = _rand


def apply_sets(sets):
    for kv in sets or []:
        k, v = kv.split("=", 1)
        old = getattr(E, k)
        setattr(E, k, type(old)(v) if not isinstance(old, bool) else v.lower() in ("1", "true", "on", "yes"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--glob", default="ebp_dashboard/pleth_capture/**/*.jsonl*")
    ap.add_argument("--set", nargs="*", help="override v7_engine globals, e.g. SMOOTH=0 N_ANCHOR=5")
    ap.add_argument("--cache", default=os.path.join(_REPO, "test_pipeline", "out",
                                                    "replay_feat_cache_%s.pkl" % E.V.FEATURE_VERSION))
    ap.add_argument("--label", default="")
    ap.add_argument("--ps-random", default="", help="P:SEED - random-timing control for the probe-shift detector")
    a = ap.parse_args()
    if os.path.exists(a.cache):
        _CACHE.update(pickle.load(open(a.cache, "rb")))
    pats = load_patients(a.glob)
    n_ep = sum(len(v) for v in pats.values())
    print("[eval] %d admissions, %d epochs, %d cuffs" % (len(pats), n_ep, sum(len(cuffs_of(v)) for v in pats.values())))
    apply_sets(a.set)
    if a.ps_random:
        pr, sd = a.ps_random.split(":")
        E.PROBE_SHIFT = "on"
        random_probe_shift(float(pr), int(sd))
    import io, contextlib
    with contextlib.redirect_stdout(io.StringIO()):
        c = score(pats)
    print(report(c, a.label or " ".join(a.set or ["current settings"])))
    print("  probe shift: good epochs %d | pending (held when on) %d | confirmed %d | transient %d" % (
        PS_EVENTS["good"], PS_EVENTS["pending"], PS_EVENTS["confirmed"], PS_EVENTS["transient"]))
    os.makedirs(os.path.dirname(a.cache), exist_ok=True)
    pickle.dump(_CACHE, open(a.cache, "wb"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
