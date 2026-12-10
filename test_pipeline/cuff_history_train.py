"""Train + score the cuff-history "take a new cuff" alert exactly as test_pipeline/CUFF_HISTORY_PREREG.md says.

    python test_pipeline/cuff_history_train.py <main checkout root> [--save]

Reads data_archive/niso206_snippets/mongo_cuff_movers_{cuffs,admissions}.csv and v8/out/*niso101*cuffs*.csv
from the main checkout. --save writes models/cuff_history/ (classifier + 2 regressors + manifest with tau
and the pass-mark result).
"""
import os
import sys
import json

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
from sklearn.model_selection import GroupKFold

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import cuff_history as CH  # noqa: E402

HP = dict(max_iter=300, learning_rate=0.06, max_depth=4, l2_regularization=2.0, random_state=0)
BUDGET = 0.20
B = 2000


def clean(d):
    d = d[d.s.between(60, 260) & d.d.between(30, 150) & (d.s > d.d + 9)]
    return d.sort_values(["adm", "t"]).drop_duplicates(["adm", "t"]).reset_index(drop=True)


def intervals(d, gmin, gmax, extra=()):
    rows = []
    for adm, g in d.groupby("adm", sort=False):
        T, S, D = g.t.values, g.s.values.astype(float), g.d.values.astype(float)
        hist = list(zip(T, S, D))
        ex = {c: g[c].values for c in extra}
        for i in range(len(g) - 1):
            gap = (T[i + 1] - T[i]) / 60.0
            if gap < gmin or gap > gmax:
                continue
            r = dict(zip(CH.FEATURES, CH.features(hist[max(0, i + 1 - CH.MAX_HIST):i + 1])))
            r.update(adm=adm, gap=gap, dS=S[i + 1] - S[i], dD=D[i + 1] - D[i])
            for c in extra:
                r[c] = ex[c][i]
            rows.append(r)
    r = pd.DataFrame(rows)
    r["move"] = ((r.dS.abs() >= 15) | (r.dD.abs() >= 10)).astype(int)
    r["dir"] = np.where(r.dS.abs() >= 15, np.sign(r.dS), np.sign(r.dD))
    r["jump"] = np.maximum(r.d_prev_s.abs() / 15.0, r.d_prev_d.abs() / 10.0).fillna(0.0)
    return r


def fit(X, y, ds, dd):
    return (HistGradientBoostingClassifier(**HP).fit(X, y), HistGradientBoostingRegressor(**HP).fit(X, ds),
            HistGradientBoostingRegressor(**HP).fit(X, dd))


def oof(r, groups, k=5):
    X = r[CH.FEATURES].values
    p = np.zeros(len(r)); ps = np.zeros(len(r)); pd_ = np.zeros(len(r))
    for tr, te in GroupKFold(k).split(X, groups=groups):
        c, rs, rd = fit(X[tr], r.move.values[tr], r.dS.values[tr], r.dD.values[tr])
        p[te] = c.predict_proba(X[te])[:, 1]; ps[te] = rs.predict(X[te]); pd_[te] = rd.predict(X[te])
    return p, ps, pd_


def pred_dir(ps, pd_):
    return np.where(np.abs(ps) >= np.abs(pd_) * 1.5, np.sign(ps), np.sign(pd_))


def stats(alert, move, dirok):
    n_a = alert.sum()
    prec = move[alert].mean() if n_a else np.nan
    base = move.mean()
    return dict(n=len(move), alerts=int(n_a), rate=alert.mean(), base=base, prec=prec, lift=prec / base if base else np.nan,
                recall=alert[move == 1].mean() if move.sum() else np.nan,
                confirmed=int((alert & (move == 1) & dirok).sum()),
                dir_ok=dirok[alert & (move == 1)].mean() if (alert & (move == 1)).sum() else np.nan)


def boot(adm, fn, seed=0):
    ad = pd.unique(adm); idx = {a: np.where(adm == a)[0] for a in ad}
    rng = np.random.RandomState(seed); out = []
    for _ in range(B):
        bi = np.concatenate([idx[a] for a in rng.choice(ad, len(ad))])
        out.append(fn(bi))
    return np.nanpercentile(out, [2.5, 97.5])


def show(tag, s):
    print("  %-28s n %5d  alerts %5d (%4.1f%%)  base %4.1f%%  precision %4.1f%%  lift %.2f  recall %4.1f%%  "
          "confirmed %4d  direction %s" % (tag, s["n"], s["alerts"], 100 * s["rate"], 100 * s["base"], 100 * s["prec"],
                                           s["lift"], 100 * s["recall"], s["confirmed"],
                                           "-" if np.isnan(s["dir_ok"]) else "%.0f%%" % (100 * s["dir_ok"])))


def main(root, save):
    snip = os.path.join(root, "data_archive", "niso206_snippets")
    n1 = pd.concat([pd.read_csv(os.path.join(root, "v8", "out", f)) for f in
                    ("niso101_local_cuffs.csv", "mongo_niso101_cuffs_2026-10-23.csv", "mongo_niso101_cuffs.csv")])
    n1 = n1.rename(columns={"ts": "t", "sbp": "s", "dbp": "d"})[["adm", "t", "s", "d"]]
    n1 = clean(n1[n1.adm != "NEXADM1005111408790"])                      # simulator QA patient
    c = pd.read_csv(os.path.join(snip, "mongo_cuff_movers_cuffs.csv"))
    A = pd.read_csv(os.path.join(snip, "mongo_cuff_movers_admissions.csv"))
    bad = set(A.adm[A.test.astype(bool)]) | set(A.adm[A.facility == "LSCF011"]) | set(n1.adm)
    c = clean(c[(~c.adm.isin(bad)) & (c.fac != "LSCF011")][["adm", "t", "s", "d", "fac"]])
    r = intervals(c, 15, 240, extra=("fac",))
    print("NISO206 hospitals: %d readings, %d intervals, %d patients, %d facilities, real moves %.1f%%"
          % (len(c), len(r), r.adm.nunique(), r.fac.nunique(), 100 * r.move.mean()))

    # 1. tau from patient-grouped OOF, frozen
    p_pat, _, _ = oof(r, r.adm.values)
    tau = float(np.quantile(p_pat, 1 - BUDGET))
    print("tau (alerts on %.0f%% of cuffs, patient-grouped OOF) = %.4f  <- frozen" % (100 * BUDGET, tau))

    # 2. P1 facility-held-out
    p, ps, pd_ = oof(r, r.fac.fillna("?").values)
    alert = p >= tau; move = r.move.values; dirok = pred_dir(ps, pd_) == r.dir.values
    jr = r.jump.values >= np.quantile(r.jump.values, 1 - BUDGET); jrule = r.jump.values >= 1.0
    jdir = (np.sign(r.d_prev_s.fillna(0).values) == r.dir.values)      # "it keeps going" direction
    print("\nP1 NISO206 facility-held-out 5-fold")
    s_m = stats(alert, move, dirok); show("MODEL", s_m)
    s_jr = stats(jr, move, jdir); show("JUMP-rank (same rate)", s_jr)
    show("JUMP rule >=15/10", stats(jrule, move, jdir))
    adm = r.adm.values
    ci_diff = boot(adm, lambda bi: move[bi][alert[bi]].mean() - move[bi][jr[bi]].mean())
    ci_lift = boot(adm, lambda bi: move[bi][alert[bi]].mean() / move[bi].mean())
    p1 = bool(s_m["lift"] >= 1.5 and ci_diff[0] > 0)
    print("  precision MODEL - JUMP-rank %+.1f pts [%+.1f, %+.1f]; lift CI [%.2f, %.2f]  ->  P1 %s"
          % (100 * (s_m["prec"] - s_jr["prec"]), 100 * ci_diff[0], 100 * ci_diff[1], ci_lift[0], ci_lift[1],
             "PASS" if p1 else "FAIL"))

    # 3. P2 NISO101 external, trained on all NISO206
    X = r[CH.FEATURES].values
    clf, rs, rd = fit(X, move, r.dS.values, r.dD.values)
    q = intervals(n1, 15, 24 * 60)
    Xq = q[CH.FEATURES].values
    pq = clf.predict_proba(Xq)[:, 1]; aq = pq >= tau; mq = q.move.values
    dq = pred_dir(rs.predict(Xq), rd.predict(Xq)) == q.dir.values
    print("\nP2 NISO101 external (%d intervals, %d patients)" % (len(q), q.adm.nunique()))
    s2 = stats(aq, mq, dq); show("MODEL gap <= 24 h", s2)
    short = q.gap.values <= 240
    show("MODEL gap <= 4 h", stats(aq[short], mq[short], dq[short]))
    jq = q.jump.values >= np.quantile(q.jump.values, 1 - BUDGET)
    show("JUMP-rank (same rate)", stats(jq, mq, np.sign(q.d_prev_s.fillna(0).values) == q.dir.values))
    ci2 = boot(q.adm.values, lambda bi: mq[bi][aq[bi]].mean() / mq[bi].mean())
    p2 = bool(ci2[0] > 1.0 and s2["dir_ok"] >= 0.60)
    print("  lift %.2f CI [%.2f, %.2f]; direction %.0f%%  ->  P2 %s"
          % (s2["lift"], ci2[0], ci2[1], 100 * s2["dir_ok"], "PASS" if p2 else "FAIL"))
    outcome = "on" if (p1 and p2) else ("shadow" if p1 else "not shipped")
    print("\nOUTCOME: %s" % outcome.upper())

    if save:
        import joblib
        od = CH.MODEL_DIR; os.makedirs(od, exist_ok=True)
        joblib.dump(clf, os.path.join(od, "move_clf.pkl")); joblib.dump(rs, os.path.join(od, "dsbp_reg.pkl"))
        joblib.dump(rd, os.path.join(od, "ddbp_reg.pkl"))
        man = dict(version="ch1.0.0", features=CH.FEATURES, threshold=tau, budget=BUDGET, hyperparams=HP,
                   trained_on="NISO206/NISO204 hospital cuffs, %d intervals, %d patients" % (len(r), r.adm.nunique()),
                   prereg="test_pipeline/CUFF_HISTORY_PREREG.md", outcome=outcome,
                   p1=dict(prec=s_m["prec"], lift=s_m["lift"], jump_rank_prec=s_jr["prec"], diff_ci=list(ci_diff), passed=p1),
                   p2=dict(prec=s2["prec"], lift=s2["lift"], lift_ci=list(ci2), dir_ok=s2["dir_ok"], passed=p2))
        json.dump(man, open(os.path.join(od, "manifest.json"), "w"), indent=1, default=float)
        print("saved", od)


if __name__ == "__main__":
    main(sys.argv[1], "--save" in sys.argv)
