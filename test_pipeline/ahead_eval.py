"""THE objective: know the next cuff >= 15 min before it is taken.

    python test_pipeline/ahead_eval.py [--lead 900]

For every cuff interval with a next cuff: the LAST value published at least --lead seconds before the
next cuff (what the ward sees then) is scored against that next cuff: SBP +-15 AND DBP +-10 ("hit"),
split by whether BP really moved (next cuff >= 15 sys or >= 10 dia from the cuff in use). On real
moves also: direction (estimate moved from the cuff in use toward the next cuff by >= 3 mmHg SBP).
Alerts: an episode raised >= lead before the next cuff, in the direction of a real move = caught.
HOLD = the cuff in use. Intervals where a variant published nothing by then count as HOLD for it
(the ward still has the cuff) and are reported as "no value".
Variants: A prod v7.0.0 | B v7.0 recipe, held-out folds | C v7.1 held-out folds | C* v7.1 shipped.
Capture caveat: a cuff's time is when the live reference changed in the capture (+-3 min).
"""
import os, sys, io, pickle, hashlib, argparse, contextlib, collections
import numpy as np
_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE); sys.path.insert(0, os.path.dirname(_HERE))
import compare_v7_configs as CMP
R, E = CMP.R, CMP.E
OUT = os.path.join(_HERE, "out")
fold = lambda a: int(hashlib.md5(str(a).encode()).hexdigest(), 16) % 5


def run(adm, cache, md, fv):
    R._CACHE.clear(); R._CACHE.update(cache); E.MODEL_DIR = md; E.V.FEATURE_VERSION = fv
    rows = CMP.pats[adm]; cuffs = R.cuffs_of(rows)
    with contextlib.redirect_stdout(io.StringIO()):
        pubs = R.replay(E.V7Engine(R.DictStore(), model_dir=md), adm, rows, cuffs)
    return cuffs, pubs


def score(cuffs, pubs, lead):
    out = []
    for i in range(len(cuffs) - 1):
        (t0, c), (t1, n) = cuffs[i], cuffs[i + 1]
        if t1 - t0 < lead:
            continue
        real, sign = R._mv(c, n)
        mine = [p for p in pubs if p["cuff_i"] == i and p["ts"] <= t1 - lead]
        v = (mine[-1]["sbp"], mine[-1]["dbp"]) if mine else c
        hit = abs(v[0] - n[0]) <= 15 and abs(v[1] - n[1]) <= 10
        hold = abs(c[0] - n[0]) <= 15 and abs(c[1] - n[1]) <= 10
        dirn = real and abs(n[0] - c[0]) >= 15 and np.sign(v[0] - c[0]) == np.sign(n[0] - c[0]) and abs(v[0] - c[0]) >= 3
        al = [p for p in pubs if p["cuff_i"] == i and p["alert_new"] and p["ts"] <= t1 - lead]
        caught = real and any((p.get("alert_dir") or 0) == sign for p in al)
        out.append(dict(real=real, hit=hit, hold=hold, dirn=dirn, novalue=not mine, alert=bool(al), caught=caught,
                        bigs=abs(n[0] - c[0]) >= 15))
    return out


def summ(per, adms):
    c = collections.Counter()
    for a in adms:
        for r in per[a]:
            k = "mv" if r["real"] else "st"
            c["n_" + k] += 1; c["hit_" + k] += r["hit"]; c["hold_" + k] += r["hold"]; c["nov_" + k] += r["novalue"]
            c["al_" + k] += r["alert"]; c["dir_" + k] += r["dirn"]; c["big"] += r["bigs"]; c["caught"] += r["caught"]
    return c


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--lead", type=float, default=900.0); a = ap.parse_args()
    c40 = pickle.load(open(os.path.join(OUT, "replay_feat_cache_bpv4.0.pkl"), "rb"))
    c41 = pickle.load(open(os.path.join(OUT, "replay_feat_cache_bpv4.1.pkl"), "rb"))
    adms = sorted(CMP.pats)
    V = {"A prod v7.0.0": lambda ad: (c40, os.path.join(OUT, "models_v700"), "bpv4.0"),
         "B v7.0 recipe (held-out)": lambda ad: (c40, os.path.join(OUT, "folds", "B", str(fold(ad))), "bpv4.0"),
         "C v7.1 (held-out)": lambda ad: (c41, os.path.join(OUT, "folds", "C", str(fold(ad))), "bpv4.1"),
         "C* v7.1 shipped": lambda ad: (c41, os.path.join(os.path.dirname(_HERE), "models", "v7"), "bpv4.1")}
    per = {}
    for name, f in V.items():
        per[name] = {ad: score(*run(ad, *f(ad)), a.lead) for ad in adms}
    pickle.dump(per, open(os.path.join(OUT, "ahead_eval_%d.pkl" % a.lead), "wb"))
    print("lead >= %d min before the next cuff | %d admissions" % (a.lead / 60, len(adms)))
    pct = lambda x, y: "%5.1f%%" % (100.0 * x / y) if y else "  n/a"
    first = True
    for name in V:
        s = summ(per[name], adms)
        if first:
            print("  intervals: %d stable, %d real moves (%d with SBP >= 15)" % (s["n_st"], s["n_mv"], s["big"]))
            print("  %-26s  stable %s   real moves %s   (all %s)" % ("HOLD (cuff in use)", pct(s["hold_st"], s["n_st"]),
                  pct(s["hold_mv"], s["n_mv"]), pct(s["hold_st"] + s["hold_mv"], s["n_st"] + s["n_mv"])))
            first = False
        print("  %-26s  stable %s   real moves %s   (all %s) | right direction on SBP moves %d/%d | "
              "alert caught move %d/%d, alerts on stable %d/%d | no value yet %d" % (
                  name, pct(s["hit_st"], s["n_st"]), pct(s["hit_mv"], s["n_mv"]),
                  pct(s["hit_st"] + s["hit_mv"], s["n_st"] + s["n_mv"]), s["dir_mv"], s["big"],
                  s["caught"], s["n_mv"], s["al_st"], s["n_st"], s["nov_st"] + s["nov_mv"]))
    # paired bootstrap on real moves and overall: C held-out vs HOLD, vs A
    rng = np.random.RandomState(0)
    def boot(f):
        d = []
        for _ in range(2000):
            s_ = list(rng.choice(adms, len(adms))); d.append(f(s_))
        return np.nanpercentile(d, [2.5, 97.5])
    def rate(name, s_, key, k):
        c = summ(per[name], s_); return 100.0 * c[key + "_" + k] / c["n_" + k] if c["n_" + k] else np.nan
    for k, lab in (("mv", "real moves"), ("st", "stable")):
        for ref in ("HOLD", "A prod v7.0.0"):
            f = (lambda s_: rate("C v7.1 (held-out)", s_, "hit", k) - rate("C v7.1 (held-out)", s_, "hold", k)) if ref == "HOLD" else \
                (lambda s_: rate("C v7.1 (held-out)", s_, "hit", k) - rate("A prod v7.0.0", s_, "hit", k))
            lo, hi = boot(f)
            print("  C held-out minus %-14s on %-10s: 95%% CI [%+.1f, %+.1f]" % (ref, lab, lo, hi))
