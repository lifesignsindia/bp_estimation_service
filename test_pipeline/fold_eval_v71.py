"""Patient-held-out comparison of v7 retrains on the NISO101 replay - see RETRAIN_V71_PREREG.md.

    python test_pipeline/fold_eval_v71.py

A  prod v7.0.0 (git models/v7 before v7.1, extracted to out/models_v700; bpv4.0 features) - reference only (trained on some replay patients)
B  train_v7 recipe, bpv4.0 features, 16 inputs  (control)
C  train_v7 recipe, bpv4.1 features, 12 inputs  (candidate)
B and C: 5 folds by md5(admission) over every patient; each fold's replay admissions are scored by a
model trained without that fold's patients.
"""
import os, sys, io, hashlib, pickle, contextlib, importlib.util, multiprocessing as mp
import numpy as np, joblib

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE); sys.path.insert(0, os.path.dirname(_HERE))
CMP = T = R = E = None                    # heavy imports happen in __main__ only (pool workers re-import this file)
OUT = os.path.join(_HERE, "out")
K = 5
DSP_NEW = os.path.join(os.path.dirname(_HERE), "bpv4_features.py")
_V = None


def fold(adm):
    return int(hashlib.md5(str(adm).encode()).hexdigest(), 16) % K


def _init(p):
    global _V
    spec = importlib.util.spec_from_file_location("bpv4_new", p)
    _V = importlib.util.module_from_spec(spec); spec.loader.exec_module(_V)


def _feat(item):
    k, x = item
    return k, _V.features_from_epoch(np.asarray(x, float), fs_in=200.0)


def new_cache():
    global CMP
    cp = os.path.join(OUT, "replay_feat_cache_bpv4.1.pkl")
    if os.path.exists(cp):
        return pickle.load(open(cp, "rb"))
    items = [((adm, r["ts"]), r["pleth"]) for adm, rows in CMP.pats.items() for r in rows]
    with mp.Pool(max(1, mp.cpu_count() - 1), initializer=_init, initargs=(DSP_NEW,)) as pool:
        res = dict(pool.map(_feat, items, chunksize=32))
    pickle.dump(res, open(cp, "wb"))
    return res


def replay(adms, cache, model_dir, fver):
    R._CACHE.clear(); R._CACHE.update(cache)
    E.MODEL_DIR = model_dir
    E.V.FEATURE_VERSION = fver                  # the engine refuses a model built on other features
    per = {}
    with contextlib.redirect_stdout(io.StringIO()):
        for adm in adms:
            per[adm] = R.score({adm: CMP.pats[adm]})
    return per


if __name__ == "__main__":
    import compare_v7_configs as CMP      # loads the replay captures (CMP.pats) and the bpv4.0 cache
    import train_v7 as T
    R, E = CMP.R, CMP.E
    real_fver = E.V.FEATURE_VERSION
    c40 = pickle.load(open(os.path.join(OUT, "replay_feat_cache_bpv4.0.pkl"), "rb")); c41 = new_cache()
    D40 = joblib.load(os.path.join(OUT, "train_feats_v40.pkl")); D41 = joblib.load(os.path.join(OUT, "train_feats_v41.pkl"))
    adms = sorted(CMP.pats)
    allp = set(adms) | set(D40["cims"]["pid"]) | set(D40["sidd"]["pid"])
    print("replay admissions %d | all patients %d | folds %s" % (
        len(adms), len(allp), np.bincount([fold(a) for a in adms], minlength=K).tolist()))
    print("training patients also in the replay: %d" % len((set(D40["cims"]["pid"]) | set(D40["sidd"]["pid"])) & set(adms)))

    per = {"A": replay(adms, c40, os.path.join(OUT, "models_v700"), "bpv4.0")}
    for tag, D, fset, cache, fver in (("B", D40, "v70", c40, "bpv4.0"), ("C", D41, "v71", c41, real_fver)):
        per[tag] = {}
        for k in range(K):
            fk = [a for a in adms if fold(a) == k]
            if not fk:
                continue
            md = os.path.join(OUT, "folds", tag, str(k))
            T.fit(D, fset, exclude=[p for p in allp if fold(p) == k], out=md, quiet=True)
            per[tag].update(replay(fk, cache, md, fver))
        print("variant %s done" % tag, flush=True)
    E.V.FEATURE_VERSION = real_fver
    pickle.dump(per, open(os.path.join(OUT, "fold_eval_v71.pkl"), "wb"))

    for tag in ("A", "B", "C"):
        m = CMP.metrics(per[tag], adms)
        print("%s  all_both %.1f%%  (HOLD %.1f%%)  slots %d  alerts confirmed %d / false %d" % (
            tag, m["all_both"], m["hold_all_both"], m["slots"], m["conf_alerts"], m["false_alerts"]))
    CMP.compare(per["B"], per["C"], "C (v7.1, bpv4.1) vs B (v7.0 recipe, bpv4.0) - patient-held-out")
    CMP.compare(per["A"], per["C"], "C vs A (prod v7.0.0; A in-sample on some patients)")
    print("\nLOPO on CIMS training pairs (secondary):")
    print("  B", T.lopo(D40, "v70"))
    print("  C", T.lopo(D41, "v71"))
