"""Next-cuff prediction from the cuff history alone (no pleth): HOLD vs patient-mean / population-mean /
time-of-day priors, patient-level bootstrap. Reads v8/out/*niso101*cuffs*.csv from the main checkout
(run from the repo root that holds them). Source of the V7_PATIENT_PRIOR numbers in docs/V7_PIPELINE.md."""
import pandas as pd, numpy as np
a = pd.read_csv("v8/out/niso101_local_cuffs.csv"); b = pd.read_csv("v8/out/mongo_niso101_cuffs_2026-10-23.csv")
c = pd.read_csv("v8/out/mongo_niso101_cuffs.csv")
d = pd.concat([a, b, c]).sort_values(["adm", "ts"]).drop_duplicates(["adm", "ts"]).reset_index(drop=True)
d = d[d.adm != "NEXADM1005111408790"]                       # simulator QA patient
d = d[(d.sbp > d.dbp + 9) & d.sbp.between(60, 260)]           # same reject rule as the cuff check
d["hour"] = ((d.ts + 19800) % 86400) / 3600.0                  # IST
rows = []
for adm, g in d.groupby("adm"):
    g = g.reset_index(drop=True)
    for i in range(1, len(g)):
        prev = g.iloc[:i]; last = g.iloc[i - 1]; nxt = g.iloc[i]
        gap = (nxt.ts - last.ts) / 3600
        if gap < 0.25 or gap > 24: continue
        rows.append(dict(adm=adm, last_s=last.sbp, last_d=last.dbp, nxt_s=nxt.sbp, nxt_d=nxt.dbp,
                         pm_s=prev.sbp.mean(), pm_d=prev.dbp.mean(), n_prev=i, gap=gap,
                         h0=last.hour, h1=nxt.hour))
r = pd.DataFrame(rows)
print("intervals", len(r), "patients", r.adm.nunique(), "| gap h median %.1f" % r.gap.median(),
      "| real moves (>=15/10): %d" % ((abs(r.nxt_s - r.last_s) >= 15) | (abs(r.nxt_d - r.last_d) >= 10)).sum())
# LOPO population mean and hour profile (4-h buckets of residual of cuff vs patient mean)
d["pmean_s"] = d.groupby("adm").sbp.transform("mean"); d["pmean_d"] = d.groupby("adm").dbp.transform("mean")
d["bucket"] = (d.hour // 4).astype(int)
def lopo_stats(adm):
    o = d[d.adm != adm]
    prof_s = (o.sbp - o.pmean_s).groupby(o.bucket).mean(); prof_d = (o.dbp - o.pmean_d).groupby(o.bucket).mean()
    return o.sbp.mean(), o.dbp.mean(), prof_s, prof_d
st = {adm: lopo_stats(adm) for adm in r.adm.unique()}
preds = {}
preds["HOLD"] = (r.last_s, r.last_d)
for k in (0.25, 0.5):
    preds["PATMEAN %.2f" % k] = (r.last_s + k * (r.pm_s - r.last_s) * (r.n_prev >= 2), r.last_d + k * (r.pm_d - r.last_d) * (r.n_prev >= 2))
pop = np.array([st[a][0] for a in r.adm]); popd = np.array([st[a][1] for a in r.adm])
preds["POP 0.25"] = (r.last_s + 0.25 * (pop - r.last_s), r.last_d + 0.25 * (popd - r.last_d))
ds = np.array([st[a][2].get(int(h1 // 4), 0) - st[a][2].get(int(h0 // 4), 0) for a, h0, h1 in zip(r.adm, r.h0, r.h1)])
dd = np.array([st[a][3].get(int(h1 // 4), 0) - st[a][3].get(int(h0 // 4), 0) for a, h0, h1 in zip(r.adm, r.h0, r.h1)])
preds["TIME-OF-DAY"] = (r.last_s + ds, r.last_d + dd)
preds["PATMEAN 0.25 + TOD"] = (preds["PATMEAN 0.25"][0] + ds, preds["PATMEAN 0.25"][1] + dd)
def met(ps, pd_, idx):
    e_s = (ps - r.nxt_s).values[idx]; e_d = (pd_ - r.nxt_d).values[idx]
    return dict(both=100 * np.mean((abs(e_s) <= 15) & (abs(e_d) <= 10)), sbp=100 * np.mean(abs(e_s) <= 15), mae=np.mean(abs(e_s)))
adms = r.adm.unique(); idx_by = {a: np.where(r.adm.values == a)[0] for a in adms}
rng = np.random.RandomState(0); B = 2000
boot_idx = [np.concatenate([idx_by[a] for a in rng.choice(adms, len(adms))]) for _ in range(B)]
allidx = np.arange(len(r)); mv = ((abs(r.nxt_s - r.last_s) >= 15) | (abs(r.nxt_d - r.last_d) >= 10)).values
print("%-20s %22s %22s %18s | real moves both" % ("", "both-in-band", "SBP+-15", "SBP MAE"))
h = preds["HOLD"]
for name, (ps, pd_) in preds.items():
    m = met(ps, pd_, allidx); mm = met(ps, pd_, np.where(mv)[0])
    if name == "HOLD":
        print("%-20s %6.1f%% %15s %6.1f%% %15s %6.2f %11s | %5.1f%%" % (name, m["both"], "", m["sbp"], "", m["mae"], "", mm["both"])); continue
    diffs = {k: [] for k in ("both", "sbp", "mae")}
    for bi in boot_idx:
        x, y = met(ps, pd_, bi), met(*h, bi)
        for k in diffs: diffs[k].append(x[k] - y[k])
    ci = {k: np.percentile(v, [2.5, 97.5]) for k, v in diffs.items()}
    hm = met(*h, allidx)
    fmt = lambda k: "%+5.1f [%+.1f,%+.1f]" % (m[k] - hm[k], ci[k][0], ci[k][1])
    print("%-20s %6.1f%% %s %6.1f%% %s %6.2f %s | %5.1f%%" % (name, m["both"], fmt("both"), m["sbp"], fmt("sbp"), m["mae"], fmt("mae"), mm["both"]))
print("\nhour profile (all patients, SBP vs patient mean, 4-h buckets IST):",
      ((d.sbp - d.pmean_s).groupby(d.bucket).agg(["mean", "count"]).round(1)).to_dict("index"))

print("\n== safety: intervals where the next cuff moved AWAY from the patient's mean by >=15 SBP")
away = ((r.nxt_s - r.last_s) * np.sign(r.last_s - r.pm_s) > 0) & (abs(r.nxt_s - r.last_s) >= 15) & (r.n_prev >= 2)
for name in ("HOLD", "PATMEAN 0.25", "PATMEAN 0.50"):
    ps, pd_ = preds[name]; e = (ps - r.nxt_s)[away]
    print("  %-14s n=%d  SBP+-15 %.0f%%  MAE %.1f  worst miss %.0f" % (name, away.sum(), 100 * np.mean(abs(e) <= 15), np.mean(abs(e)), abs(e).max()))
hi = away & (r.nxt_s >= 160)
for name in ("HOLD", "PATMEAN 0.50"):
    ps, _ = preds[name]; e = (ps - r.nxt_s)[hi]
    print("  rising to >=160: %-14s n=%d  mean shown %.0f vs cuff %.0f" % (name, hi.sum(), ps[hi].mean(), r.nxt_s[hi].mean()))
print("  max pull applied by PATMEAN 0.50: %.1f mmHg SBP (p95 %.1f)" % (abs(0.5 * (r.pm_s - r.last_s)).max(), np.percentile(abs(0.5 * (r.pm_s - r.last_s)), 95)))

def guarded(k=0.5, cap=10.0):
    ps_, pd2 = [], []
    for ls, ld, ms, md, n in zip(r.last_s, r.last_d, r.pm_s, r.pm_d, r.n_prev):
        if n < 2:
            ps_.append(ls); pd2.append(ld); continue
        p_s = float(np.clip(k * (ms - ls), -cap, cap)); p_d = float(np.clip(k * (md - ld), -cap, cap))
        if (ls >= 140 and p_s < 0) or (ls <= 90 and p_s > 0):
            p_s = p_d = 0.0                      # never make a high reading look lower / a low one higher
        ps_.append(ls + p_s); pd2.append(ld + p_d)
    return pd.Series(ps_, index=r.index), pd.Series(pd2, index=r.index)
preds2 = {"HOLD": preds["HOLD"], "GUARDED PATMEAN 0.50": guarded(0.5)}
print("\n== guarded")
for name in preds2:
    ps, pd_ = preds2[name]
    m = met(ps, pd_, allidx); mm = met(ps, pd_, np.where(mv)[0])
    diffs = [met(ps, pd_, bi)["both"] - met(*h, bi)["both"] for bi in boot_idx]
    e = (ps - r.nxt_s)[away]
    print("  %-22s both %.1f%% (diff %+.1f [%+.1f,%+.1f]) | SBP+-15 %.1f%% | MAE %.2f | real moves both %.1f%% | away-moves MAE %.1f"
          % (name, m["both"], m["both"] - met(*h, allidx)["both"], *np.percentile(diffs, [2.5, 97.5]), m["sbp"], m["mae"], mm["both"], np.mean(abs(e))))
