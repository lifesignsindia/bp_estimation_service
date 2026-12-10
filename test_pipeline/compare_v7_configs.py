"""Paired per-admission bootstrap: does a v7 setting change really beat the current engine?

    python test_pipeline/compare_v7_configs.py --alt SMOOTH_SHRINK=0.25
    python test_pipeline/compare_v7_configs.py --alt PROBE_SHIFT=on
    python test_pipeline/compare_v7_configs.py --dsp path/to/other_bpv4_features.py

Both sides replay the same captures (see replay_eval_v7.py); admissions are resampled 2000 times
and the 95% interval of each difference is printed (* = excludes 0). On the CIMS captures random
baseline corrections alone move stable-interval accuracy by up to ~14 points, so a single-run
difference means nothing without its interval.
"""
import sys, os, io, contextlib, pickle, collections, importlib.util, numpy as np
_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE); sys.path.insert(0, os.path.dirname(_HERE))
os.chdir(os.path.dirname(_HERE))
import replay_eval_v7 as R
E = R.E
# the cache file is per feature version: features from another bpv4 version would be fed to a model
# trained on this one without any error
_CP = "test_pipeline/out/replay_feat_cache_%s.pkl" % E.V.FEATURE_VERSION
base_cache = pickle.load(open(_CP, "rb")) if os.path.exists(_CP) else {}
pats = R.load_patients("ebp_dashboard/pleth_capture/**/*.jsonl*")
DEFAULTS = {k: getattr(E, k) for k in ("SMOOTH_SHRINK", "SMOOTH_ALPHA", "PROBE_SHIFT", "ALERT_REZERO", "N_ANCHOR", "SMOOTH")}

DSP_PATH = [None]


def masked_module():
    spec = importlib.util.spec_from_file_location("bpv4_alt", DSP_PATH[0])
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m

def run(sets, dsp="base"):
    for k, v in DEFAULTS.items(): setattr(E, k, v)
    for k, v in sets.items(): setattr(E, k, v)
    R._CACHE.clear()
    if dsp == "base":
        R._CACHE.update(base_cache); R._REAL = E.V.features_from_epoch
    else:
        cp = "test_pipeline/out/replay_feat_cache_%s.pkl" % os.path.basename(DSP_PATH[0]).replace(".py", "")
        if os.path.exists(cp): R._CACHE.update(pickle.load(open(cp, "rb")))
        R._REAL = masked_module().features_from_epoch
    # replay_eval_v7._cached reads the module-global _REAL
    per = {}
    with contextlib.redirect_stdout(io.StringIO()):
        for adm, rows in pats.items():
            per[adm] = R.score({adm: rows})
    if dsp != "base":
        pickle.dump(dict(R._CACHE), open("test_pipeline/out/replay_feat_cache_%s.pkl" % os.path.basename(DSP_PATH[0]).replace(".py", ""), "wb"))
    return per

def metrics(per, adms):
    c = collections.Counter()
    for a in adms:
        for k, v in per[a].items():
            if k != "alert_vs": c[k] += v
    f = lambda a, b: 100.0 * c[a] / c[b] if c[b] else np.nan
    return dict(stable_both=f("v7_b_st", "v7_n_st"), stable_sbp=f("v7_s_st", "v7_n_st"),
                move_sbp=f("v7_s_mv", "v7_n_mv"), move_both=f("v7_b_mv", "v7_n_mv"),
                all_both=100.0 * (c["v7_b_st"] + c["v7_b_mv"]) / max(c["v7_n_st"] + c["v7_n_mv"], 1),
                all_map=100.0 * (c["v7_m_st"] + c["v7_m_mv"]) / max(c["v7_n_st"] + c["v7_n_mv"], 1),
                false_alerts=c["al_false"], conf_alerts=c["al_conf"], slots=c["v7_n_st"] + c["v7_n_mv"],
                hold_all_both=100.0 * (c["hold_b_st"] + c["hold_b_mv"]) / max(c["v7_n_st"] + c["v7_n_mv"], 1))

def compare(ref, alt, label, B=2000, seed=0):
    adms = sorted(ref); rng = np.random.RandomState(seed)
    m_ref, m_alt = metrics(ref, adms), metrics(alt, adms)
    keys = ["stable_both", "move_sbp", "all_both", "all_map", "false_alerts", "conf_alerts"]
    boots = {k: [] for k in keys}
    for _ in range(B):
        s = list(rng.choice(adms, len(adms)))
        a, b = metrics(ref, s), metrics(alt, s)
        for k in keys: boots[k].append(b[k] - a[k])
    out = ["== %s   (slots %d -> %d)" % (label, m_ref["slots"], m_alt["slots"])]
    for k in keys:
        lo, hi = np.nanpercentile(boots[k], [2.5, 97.5])
        out.append("   %-13s %6.1f -> %6.1f   diff %+6.1f  95%% CI [%+.1f, %+.1f]%s" % (
            k, m_ref[k], m_alt[k], m_alt[k] - m_ref[k], lo, hi, "  *" if (lo > 0 or hi < 0) else ""))
    print("\n".join(out)); sys.stdout.flush()

if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--alt", nargs="*", default=[], help="v7_engine globals for the alternative, KEY=VAL")
    ap.add_argument("--dsp", default=None, help="alternative bpv4_features.py for the alternative")
    a = ap.parse_args()
    alt = {}
    for kv in a.alt:
        k, v = kv.split("=", 1)
        old = DEFAULTS.get(k, getattr(E, k))
        alt[k] = (v.lower() in ("1", "true", "on", "yes")) if isinstance(old, bool) else type(old)(v)
    DSP_PATH[0] = a.dsp
    ref = run({})
    m = metrics(ref, sorted(ref))
    print("reference (current settings): all-slots both %.1f%% vs HOLD %.1f%%" % (m["all_both"], m["hold_all_both"]))
    compare(ref, run(alt, dsp="alt" if a.dsp else "base"), " ".join(a.alt + ([("dsp=" + a.dsp)] if a.dsp else [])) or "no change")
