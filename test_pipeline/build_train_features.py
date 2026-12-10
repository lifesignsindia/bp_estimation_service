"""Recompute the v7 TRAINING features from raw waveforms with a given DSP module.

    python test_pipeline/build_train_features.py --dsp bpv4_features.py --out test_pipeline/out/train_feats_v41.pkl

Sources (model_lab/ in the main checkout, not in git):
  CIMS        model_lab/_scratch/cims_raw_cache.pkl   13,590 NISO101 epochs @ 200 Hz with live ref_s/ref_d/ref_t
  Siddaganga  ebp_dashboard/pleth_capture/**/*.jsonl* NISO101 epochs before 2026-08-10 (CIMS day 1),
              de-duplicated on waveform md5, 200 Hz, + ebp_dashboard/csv/MASTER_15min_ALL.csv reference
              timeline - the recipe of model_lab/_scratch/sidd_build_v2.py, whose source folder (root
              pleth_capture/) no longer exists; its files are in ebp_dashboard/pleth_capture/.
Output: dict(cims=dict(F, Q, pid, ts, ref_s, ref_d, ref_t), sidd=dict(...), names, dsp, feature_version)
"""
import os, sys, glob, gzip, json, hashlib, argparse, importlib.util, multiprocessing as mp
import collections
import numpy as np, pandas as pd, joblib
from datetime import timezone, timedelta

MAIN = r"C:/Users/saish/OneDrive/Attachments/Documents/porject/new_esti"
_V = None


def _load(path):
    spec = importlib.util.spec_from_file_location("bpv4_dsp", path)
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m


def _init(path):
    global _V
    _V = _load(path)


def _one(x):
    f, q = _V.features_from_epoch(np.asarray(x, float), fs_in=200.0)
    n = len(_V.NAMES)
    if f is None:
        return np.full(n, np.nan), np.full(3, np.nan)
    return np.asarray(f, float), np.asarray(q, float)


def sidd_epochs():
    IST = timezone(timedelta(hours=5, minutes=30))
    m = pd.read_csv(os.path.join(MAIN, "ebp_dashboard/csv/MASTER_15min_ALL.csv")).dropna(subset=["ref_sbp"])
    m["dt"] = pd.to_datetime(m["date"].astype(str) + " " + m["time"].astype(str), errors="coerce")
    m = m.dropna(subset=["dt"]); m["ep"] = m["dt"].dt.tz_localize(IST).astype("int64") / 1e9
    refs = {}
    for adm, g in m.sort_values("dt").groupby("admission"):
        seq = []
        for row in g.itertuples():
            rs = float(row.ref_sbp); rd = float(row.ref_dbp) if pd.notna(getattr(row, "ref_dbp", np.nan)) else np.nan
            if not seq or rs != seq[-1][1]:
                seq.append((float(row.ep), rs, rd))
        refs[adm] = seq
    X, meta = [], []
    CIMS_DAY1 = 1786300200.0           # 2026-08-10 00:00 IST
    seen = collections.defaultdict(set)
    for f in sorted(glob.glob(os.path.join(MAIN, "ebp_dashboard", "pleth_capture", "**", "*.jsonl*"), recursive=True)):
        op = gzip.open if f.endswith(".gz") else open
        for line in op(f, "rt", encoding="utf-8"):
            try:
                d = json.loads(line)
            except Exception:
                continue
            if d.get("deviceName") not in (None, "NISO101"):
                continue
            adm = d.get("admissionId")
            if adm not in refs:
                continue
            raw = (d.get("pleth") or {}).get("rawData") or []; ep = d.get("epochTime")
            if len(raw) < 1200 or not isinstance(ep, (int, float)) or ep <= 0:
                continue
            ep = ep / 1000.0 if ep > 1e11 else float(ep)
            if ep >= CIMS_DAY1:
                continue
            a = np.asarray([v for v in raw if isinstance(v, (int, float))], float)
            if np.std(a) < 1e-6:
                continue
            h = hashlib.md5(a.tobytes()).hexdigest()
            if h in seen[adm]:
                continue
            seen[adm].add(h)
            rv = None
            for t, s_, d_ in refs[adm]:
                if t <= float(ep) + 300:
                    rv = (s_, d_, t)
                else:
                    break
            if rv is None:
                continue
            X.append(a); meta.append((adm, float(ep), rv[0], rv[1], rv[2]))
    return X, meta


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--dsp", required=True); ap.add_argument("--out", required=True)
    a = ap.parse_args()
    dsp = os.path.abspath(a.dsp); V = _load(dsp)
    C = joblib.load(os.path.join(MAIN, "model_lab/_scratch/cims_raw_cache.pkl"))
    SX, SM = sidd_epochs()
    print("CIMS %d epochs | Siddaganga %d unique epochs" % (len(C["sig"]), len(SX)), flush=True)
    with mp.Pool(max(1, mp.cpu_count() - 1), initializer=_init, initargs=(dsp,)) as pool:
        rc = pool.map(_one, C["sig"], chunksize=64)
        rs = pool.map(_one, SX, chunksize=64)
    out = dict(names=list(V.NAMES), dsp=dsp, feature_version=getattr(V, "FEATURE_VERSION", "bpv4.0"),
               cims=dict(F=np.array([r[0] for r in rc]), Q=np.array([r[1] for r in rc]), pid=np.asarray(C["pid"]),
                         ts=np.asarray(C["ts"], float), ref_s=np.asarray(C["ref_s"], float),
                         ref_d=np.asarray(C["ref_d"], float), ref_t=np.asarray(C["ref_t"], float)),
               sidd=dict(F=np.array([r[0] for r in rs]), Q=np.array([r[1] for r in rs]),
                         pid=np.array([m[0] for m in SM]), ts=np.array([m[1] for m in SM]),
                         ref_s=np.array([m[2] for m in SM]), ref_d=np.array([m[3] for m in SM]),
                         ref_t=np.array([m[4] for m in SM])))
    joblib.dump(out, a.out, compress=3)
    for k in ("cims", "sidd"):
        Q = out[k]["Q"]; print(k, "features computed:", int(np.isfinite(Q[:, 0]).sum()), "of", len(Q))
    print("->", a.out)
