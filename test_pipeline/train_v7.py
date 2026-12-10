"""Train a v7 delta model (SBP + DBP) - the recipe of model_lab/freeze_v7_single.py, made reusable.

    python test_pipeline/train_v7.py --feats test_pipeline/out/train_feats_v41.pkl --set v71 --out models/v7

feats   output of build_train_features.py (CIMS + Siddaganga features recomputed from raw waveforms)
set     v70 = the 16 v7.0.0 inputs (bpv4.0 features), gate core aix/ri/ipa/dvp_time/stiffness_idx
        v71 = 12 inputs: v7.0 minus ri (= aix + 1), si_crest (= 0.1 / crest_time), stiffness_idx
              (= 1 / dvp_time) and aging_index (NaN unless c, d, e all found); gate core aix/ipa
exclude patients left out of training (fold evaluation)

Recipe (unchanged from v7.0.0): GOOD epochs (beats >= 10, template corr >= 0.90, gate core present);
per patient, the median feature vector of every reference level with >= 6 epochs (Siddaganga >= 4);
every pair of levels -> (features_b - features_a, BP_b - BP_a), added in both directions so the mean
change is 0; StandardScaler + HistGradientBoosting (300 iters, lr 0.06, depth 4, l2 2.0).
NaN features are filled with the median of the GOOD training epochs (v7.0.0 used MIMIC medians).
"""
import os, sys, json, argparse, datetime
import numpy as np, joblib
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.preprocessing import StandardScaler

V70 = ["crest_time", "dvp_time", "stiffness_idx", "si_crest", "pulse_width_50", "pulse_width_25",
       "pulse_width_75", "aix", "ri", "ipa", "max_upstroke", "upstroke_ratio", "apg_b_a", "aging_index",
       "auc_norm", "decay_slope"]
SETS = {
    "v70": dict(features=V70, core=["aix", "ri", "ipa", "dvp_time", "stiffness_idx"], version="v7.0-retrain"),
    "v71": dict(features=[f for f in V70 if f not in ("ri", "si_crest", "stiffness_idx", "aging_index")],
                core=["aix", "ipa"], version="v7.1.0"),
}
CAP, N_ANCHOR = 25.0, 6


def HGB():
    return HistGradientBoostingRegressor(max_iter=300, learning_rate=0.06, max_depth=4,
                                         l2_regularization=2.0, random_state=0)


def level_pairs(Fm, g, y, lvl, min_ep):
    X, Y, G = [], [], []
    for p in sorted(set(g)):
        k = np.where(g == p)[0]; by = {}
        for u in sorted(set(lvl[k])):
            kk = k[lvl[k] == u]
            if len(kk) >= min_ep and np.isfinite(y[kk]).all():
                by[u] = (np.median(Fm[kk], 0), float(np.median(y[kk])))
        ks = sorted(by)
        for i, a in enumerate(ks):
            for b in ks[i + 1:]:
                fa, ya = by[a]; fb, yb = by[b]
                X.append(fb - fa); Y.append(yb - ya); G.append(p)
                X.append(fa - fb); Y.append(ya - yb); G.append(p)
    return np.array(X), np.array(Y), np.array(G)


def prepare(D, fset):
    """Per cohort: (filled features of GOOD epochs, pid, ref_s, ref_d, level, min_ep) and the medians."""
    names = D["names"]; S = SETS[fset]
    cols = [names.index(n) for n in S["features"]]; core = [S["features"].index(c) for c in S["core"]]
    parts = []
    for coh, min_ep in (("cims", N_ANCHOR), ("sidd", 4)):
        c = D[coh]; F = c["F"][:, cols]; Q = c["Q"]
        ok = np.isfinite(Q[:, 0]) & (Q[:, 0] >= 10) & (Q[:, 1] >= 0.90) & ~np.isnan(F[:, core]).any(1)
        lvl = c["ref_t"] if coh == "cims" else np.round(c["ref_s"], 1)
        parts.append((coh, F[ok], c["pid"][ok], c["ref_s"][ok], c["ref_d"][ok], lvl[ok], min_ep))
    med = np.nanmedian(np.vstack([p[1] for p in parts]), 0)
    return parts, med


def fit(D, fset, exclude=(), out=None, quiet=False):
    S = SETS[fset]; parts, med = prepare(D, fset); exclude = set(exclude)
    man = {"trained": datetime.datetime.now().strftime("%Y-%m-%d %H:%M"), "features": S["features"],
           "n_features": len(S["features"]), "gate_core": S["core"], "cap_mmHg": CAP,
           "n_anchor_epochs": N_ANCHOR, "version": S["version"], "feature_version": D["feature_version"],
           "gate": "beats>=10, template_corr>=0.90, gate_core present",
           "apply_to": "MEDIAN of the clean epochs in a 15-minute slot, never a single epoch",
           "recipe": "test_pipeline/train_v7.py (freeze_v7_single recipe, NaN fill = NISO101 training medians)",
           "excluded_patients": len(exclude)}
    models = {}
    for tag, yi in (("sbp", 3), ("dbp", 4)):
        Xs, Ys, Gs = [], [], []
        for coh, F, pid, rs, rd, lvl, min_ep in parts:
            keep = np.array([p not in exclude for p in pid], bool)
            Fi = np.where(np.isnan(F[keep]), med, F[keep])
            y = (rs if yi == 3 else rd)[keep]
            X, Y, G = level_pairs(Fi, pid[keep], y, lvl[keep], min_ep)
            if len(X):
                Xs.append(X); Ys.append(Y); Gs.append(G)
                man["%s_pairs_%s" % (tag, coh)] = int(len(X))
        X, Y, G = np.vstack(Xs), np.concatenate(Ys), np.concatenate(Gs)
        sc = StandardScaler().fit(X); m = HGB().fit(sc.transform(X), Y)
        models[tag] = (m, sc)
        man["%s_pairs" % tag] = int(len(X)); man["%s_patients" % tag] = int(len(set(G)))
        man["%s_median_abs_dBP" % tag] = float(np.median(np.abs(Y)))
        if not quiet:
            print("%s: %d pairs from %d patients | median |dBP| %.1f" % (tag.upper(), len(X), len(set(G)),
                                                                         np.median(np.abs(Y))))
    if out:
        os.makedirs(out, exist_ok=True)
        for tag, (m, sc) in models.items():
            joblib.dump(m, os.path.join(out, "v7_%s.pkl" % tag))
            joblib.dump(sc, os.path.join(out, "v7_scaler_%s.pkl" % tag))
        json.dump(man, open(os.path.join(out, "v7_manifest.json"), "w"), indent=2)
        json.dump({"source": "GOOD NISO101 training epochs (CIMS + Siddaganga), %s" % D["feature_version"],
                   "medians": {n: float(v) for n, v in zip(S["features"], med)}},
                  open(os.path.join(out, "feature_medians.json"), "w"), indent=2)
    return models, man, med


def lopo(D, fset):
    """Leave-one-patient-out on the CIMS level pairs: corr(pred, true dSBP) and direction on |dSBP| >= 10."""
    parts, med = prepare(D, fset)
    coh, F, pid, rs, rd, lvl, min_ep = parts[0]
    Fi = np.where(np.isnan(F), med, F)
    X, Y, G = level_pairs(Fi, pid, rs, lvl, min_ep)
    P = np.full(len(Y), np.nan)
    for p in sorted(set(G)):
        m, sc = fit(D, fset, exclude=[p], quiet=True)[0]["sbp"]
        k = G == p
        P[k] = np.clip(m.predict(sc.transform(X[k])), -CAP, CAP)
    big = np.abs(Y) >= 10
    return dict(pairs=int(len(Y)), patients=int(len(set(G))), corr=float(np.corrcoef(P, Y)[0, 1]),
                direction_big=float(np.mean(np.sign(P[big]) == np.sign(Y[big]))), n_big=int(big.sum()))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--feats", required=True); ap.add_argument("--set", required=True, choices=sorted(SETS))
    ap.add_argument("--out"); ap.add_argument("--lopo", action="store_true")
    a = ap.parse_args()
    D = joblib.load(a.feats)
    fit(D, a.set, out=a.out)
    if a.lopo:
        print("LOPO (CIMS):", lopo(D, a.set))
