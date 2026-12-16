"""End-to-end test of the v7 pipeline through process_vitals, with no Kafka and no Redis server.

    python test_pipeline/test_v7_pipeline.py

Redis is replaced by fakeredis BEFORE vitals_standalone is imported, so the real module-level
Redis connect succeeds against an in-memory store. Real NISO101 epochs from the dashboard's
pleth capture are used so the v7 quality gate sees genuine morphology.

Checks
  1. a cuff, then epochs every 180 s -> no model value published until the anchor is built
  1b. EARLY first value: once the anchor is built and the open slot has 2 good scored epochs, ONE
      value is published at once (window.early=true, LOW, no alert), before the slot ends; the
      slot still publishes its own value at its end, and run / alert counting is unchanged
  2. exactly one success/alert payload per closed slot, none in between
  7. CALIBRATING: from the first epoch after a cuff, the cuff itself is published (confidence
     CALIBRATING) at most once per slot, and never again once the first 15-min value is out;
     a new cuff restarts it with the new value; V7_CAL_PUBLISH=0 switches it off
  8. output contract: every result is the INPUT packet with our fields added (no input field
     renamed or changed, facilityId kept on cuff packets too) and carries display + error_code;
     success/alert carry display=true and integer bp.estimated_sbp/dbp/map (map = (s+2d)/3);
     every other status carries display=false and never a lowercase estimate; accumulating
     carries its per-epoch value as integer bp.Estimated_sbp/dbp/map (capital E) for storage;
     an estimate outside the valid range is published as error ESTIMATE_OUT_OF_RANGE and is
     never sent under either casing
  3. flat and noisy epochs are dropped from the slot (poor_signal, not published, not counted)
  4. the published payload keeps the legacy shape (bp block, sqi, pleth, hemoglobin, estimated_glucose, _meta)
  5. a cuff beyond +-15/+-10 of the anchor rebuilds it and clears any alert
  5b. a cuff within +-15/+-10 (manual too) keeps the anchor, its baseline and the run, and
      retires the alert; an older replayed cuff cannot become the anchor
  6. a forced +20 mmHg delta raises an alert only after two ESTABLISHED breaching slots, and
     it stays latched until the next cuff
  10. smoothing: a steady v7 change is shown as half of it (anchor + 0.5 x EMA change), the
      alert still reads the raw median; V7_SMOOTH=off publishes the raw slot median
  9b. NISO204 packets are not processed at all (no output, no device lock)
  11. change check: closed slots carry change_check (shadow, quiet at baseline); signals past
      the threshold in 2 slots raise it (direction up, 'take a manual cuff') without touching the
      alert; live mode publishes it as alert BP_MAY_HAVE_CHANGED; any new cuff retires it
"""
import os
import sys
import json
import glob

os.environ.setdefault("EBP_ALLOWED_FACILITY", "CF1315821527")
os.environ.setdefault("REDIS_HOST", "localhost")

import fakeredis                       # noqa: E402
import redis as _redis_mod             # noqa: E402
_redis_mod.Redis = fakeredis.FakeRedis  # patch BEFORE the pipeline connects

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _REPO)
import numpy as np                     # noqa: E402
import vitals_standalone as VS         # noqa: E402
import bpv4_features as V              # noqa: E402
import v7_engine as E7                 # noqa: E402

CAL_DEFAULT = E7.CAL_PUBLISH           # what the image ships with (V7_CAL_PUBLISH unset -> off)
E7.CAL_PUBLISH = True                  # sections 1-7 exercise CALIBRATING; 7b checks it switched off

FAC = "CF1315821527"
ADM = "ADM_TEST_V7"


def good_epochs(n_needed=40):
    """Real NISO101 epochs that pass the v7 GOOD gate, from the capture files."""
    eng = VS.v7_engine
    picked = []
    for path in sorted(glob.glob(os.path.join(_REPO, "ebp_dashboard", "pleth_capture", "ADM*.jsonl"))):
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                try:
                    r = json.loads(line)
                    s = r["pleth"]["rawData"]
                except Exception:
                    continue
                if len(s) < 1200 or np.std(s) < 1:
                    continue
                f, q = V.features_from_epoch(np.asarray(s, float), fs_in=200.0)
                if f is None:
                    continue
                fv = np.asarray(f, float)[eng._cols]
                if q[0] >= 10 and q[1] >= 0.90 and not np.isnan(fv[eng._core_idx]).any():
                    picked.append([int(v) for v in s])
                    if len(picked) >= n_needed:
                        return picked
    return picked


def cuff(sbp, dbp, ts, manual=False, adm=ADM):
    m = {"admissionId": adm, "facilityId": FAC, "epochTime": int(ts * 1000),
         "device": {"deviceName": "NISO206", "deviceType": "BP"},
         "bp": {"BPSYS": sbp, "BPDIA": dbp, "BP_ERROR": 0}}
    if manual:
        m["isManual"] = True
    return m


_HR = {}


def _pleth_hr(samples):
    """The epoch's own pleth heart rate, so the device PR in a test packet agrees with its waveform
    (v7's sample-rate check compares the two); 72 when the epoch has no features."""
    k = hash(tuple(samples[:50])) ^ len(samples)
    if k not in _HR:
        f, _ = V.features_from_epoch(np.asarray(samples, float), fs_in=200.0) if len(samples) >= 1200 else (None, None)
        hr = f[V.NAMES.index("hr")] if f is not None else np.nan
        _HR[k] = int(round(hr)) if np.isfinite(hr) else 72
    return _HR[k]


def epoch(samples, ts, pr=None, adm=ADM):
    return {"admissionId": adm, "facilityId": FAC, "patientId": "P1", "patientName": "Test",
            "epochTime": int(ts * 1000), "seqNum": 1, "seqPart": 1,
            "device": {"deviceName": "NISO101", "deviceType": "BP_SPO2"},
            "spo2": {"SPO2": 98, "PR_ALL": [pr if pr is not None else _pleth_hr(samples)] * 10},
            "pleth": {"plethWave": list(samples)}}


def run():
    fails = []

    def check(cond, msg):
        print(("  PASS " if cond else "  FAIL ") + msg)
        if not cond:
            fails.append(msg)

    eps = good_epochs(40)
    print(f"[setup] {len(eps)} GOOD real epochs available")
    if "V7_CAL_PUBLISH" not in os.environ:
        check(CAL_DEFAULT is False, "CALIBRATING is OFF by default (V7_CAL_PUBLISH unset)")
    assert len(eps) >= 24, "need real NISO101 capture files under ebp_dashboard/pleth_capture"

    VS.v7_engine.reset(ADM)
    VS._redis.flushall()
    VS.CH_MODE = "off"                      # sections 1-15 run without the cuff-history alert; 16 tests it
    # epochTime must be within a day of the wall clock or the pipeline falls back to time.time()
    import time as _time
    _now = _time.time()
    t0 = _now - (_now % 900) + 30                            # 30 s into the current slot
    t = t0
    published, statuses, cals, allr = [], [], [], []
    first_real_t = None

    # ---- 1. cuff, then epochs every 180 s -------------------------------------------------
    r = VS.process_vitals(cuff(120, 80, t))
    check(r["status"] == "ignored", "cuff packet is ignored (stored as reference)")
    allr.append(r)
    for i in range(30):                                        # 90 minutes of epochs
        t += 180
        r = VS.process_vitals(epoch(eps[i % len(eps)], t))
        statuses.append(r.get("confidence") or r["status"])
        allr.append(r)
        if r.get("confidence") == "CALIBRATING":
            cals.append((t, r))
        elif r["status"] in ("success", "alert"):
            published.append(r)
            if first_real_t is None:
                first_real_t = t
    print("  statuses:", statuses)
    check(all(st in ("accumulating", "CALIBRATING") for st in statuses[:6])
          and VS.v7_engine.load_state(ADM)["anchor_f"] is not None,
          "first 6 good epochs build the anchor and publish no model value")

    # ---- 7. CALIBRATING = the cuff, once per slot, until the first 15-min value -----------
    c0 = cals[0][1] if cals else {}
    check(statuses[0] == "CALIBRATING" and c0.get("status") == "success",
          "the FIRST epoch after the cuff publishes a CALIBRATING success payload")
    check(c0.get("bp", {}).get("estimated_sbp") == 120 and c0.get("bp", {}).get("estimated_dbp") == 80
          and c0["bp"].get("reference_sbp") == 120 and c0.get("alert") == "" and c0.get("reading_count") == 0,
          "CALIBRATING value is the cuff 120/80, no alert, reading_count 0")
    cal_slots = [int(tt) // 900 for tt, _ in cals]
    check(len(cal_slots) == len(set(cal_slots)), f"at most one CALIBRATING payload per slot ({len(cals)} in {len(set(cal_slots))} slots)")
    check(all(tt < first_real_t for tt, _ in cals), "no CALIBRATING payload after the first 15-min value")
    check(published and published[0]["confidence"] == "LOW", "the first model value after CALIBRATING is LOW")
    for k in ("status", "admissionId", "deviceName", "deviceType", "timestamp", "reading_count", "confidence",
              "bp", "alert", "sqi", "trending", "morphology_change", "window", "pleth", "message", "patientId"):
        check(k in c0, f"CALIBRATING payload has '{k}'")
    n_slots = len({int(s) // 900 for s in np.arange(t0 + 180 * 7, t + 1, 180)})
    early = [x for x in published if x.get("window", {}).get("early")]
    slots_pub = [x for x in published if not x.get("window", {}).get("early")]
    check(len(early) == 1 and published[0] is early[0], "exactly one EARLY value per cuff, and it is the first value")
    e0 = early[0] if early else {}
    check(e0.get("confidence") == "LOW" and e0.get("alert") == "" and e0.get("window", {}).get("good_epochs") == 2
          and "early" in e0.get("message", ""), "early value: LOW, no alert, from exactly 2 good epochs")
    check(bool(slots_pub) and slots_pub[0]["window"]["start"] == e0["window"]["start"]
          and slots_pub[0]["confidence"] == "LOW" and slots_pub[0]["window"]["good_epochs"] >= 2,
          "the same slot still publishes its full value at its end, still LOW (early did not count as a slot)")
    check(len(slots_pub) >= 2 and slots_pub[1]["confidence"] == "HIGH", "the next slot is HIGH, as before")
    check(1 <= len(slots_pub) <= n_slots, f"published {len(slots_pub)} slot payloads for ~{n_slots} slots touched (one per closed slot)")
    check(all(st in ("accumulating", "CALIBRATING", "LOW", "HIGH", "poor_signal") for st in statuses),
          "no unexpected statuses")

    # ---- 4. payload shape -------------------------------------------------------------------
    p = published[0]
    for k in ("status", "admissionId", "deviceName", "deviceType", "timestamp", "reading_count",
              "bp", "sqi", "trending", "morphology_change", "pleth", "message", "patientId", "patientName"):
        check(k in p, f"payload has '{k}'")
    for k in ("estimated_sbp", "estimated_dbp", "category", "trend", "BP_ERROR", "reference_sbp", "reference_dbp"):
        check(k in p["bp"], f"bp block has '{k}'")
    check(p["deviceName"] == "NISO101" and p["pleth"].get("plethWave"), "deviceName mapped and the input pleth block passed through")
    check(p["bp"]["reference_sbp"] == 120 and p["bp"]["reference_dbp"] == 80, "reference in payload is the live cuff")
    check(abs(p["bp"]["estimated_sbp"] - 120) <= 25 and abs(p["bp"]["estimated_dbp"] - 80) <= 25, "estimate is cuff +- cap")
    check(("hemoglobin" in p) and ("estimated_glucose" in p) and ("glucose" not in p),
          "Hb and glucose came from the legacy engine (glucose sent as estimated_glucose)")
    print("  sample payload:", json.dumps({k: v for k, v in p.items() if k != "pleth"})[:600])

    # ---- 3. flat and noisy epochs are dropped ---------------------------------------------
    st_before = VS.v7_engine.load_state(ADM)
    n_good_before = len(st_before["win"])
    t += 180
    r_flat = VS.process_vitals(epoch([2048] * 3600, t))
    t += 180
    rng = np.random.default_rng(0)
    r_noise = VS.process_vitals(epoch((2048 + 300 * rng.standard_normal(3600)).astype(int), t))
    st_after = VS.v7_engine.load_state(ADM)
    check(r_flat["status"] == "poor_signal", f"flat epoch -> poor_signal ({r_flat['message'][:60]})")
    check(r_noise["status"] == "poor_signal", f"noise epoch -> poor_signal (q={r_noise['sqi'].get('v7_quality')})")
    check(len(st_after["win"]) == n_good_before or st_after["win_key"] != st_before["win_key"],
          "dropped epochs did not enter the slot")

    # ---- 9. NISO101 120 Hz variant (LEPU-made, fw "RI…", 2160 samples per 18 s) -----------
    from scipy import signal as _sig
    lepu = [int(v) for v in _sig.resample(np.asarray(eps[2], float), 2160)]      # same 18 s at 120 Hz
    for fw, label in (("RI0.0.3e", "fw RI"), ("Unknown", "fw Unknown, 2160 samples")):
        pk = epoch(lepu, t + 1)
        pk["admissionId"] = "ADM_TEST_LEPU"
        pk["device"] = {"deviceName": "NISO101", "deviceType": "NISO101", "fwVersion": fw}
        rq = VS.process_vitals(pk)
        check((rq.get("sqi") or {}).get("v7_quality") == "GOOD",
              f"120 Hz NISO101 ({label}) is read at 120 Hz and passes v7 (q={(rq.get('sqi') or {}).get('v7_quality')})")
    # a cut-short BerryMed (200 Hz) packet that happens to be 2160 long stays at 200 Hz
    cut = list(eps[3][:2160])
    pk = epoch(cut, t + 2); pk["admissionId"] = "ADM_TEST_BERRY_CUT"
    pk["device"] = {"deviceName": "NISO101", "deviceType": "NISO101", "fwVersion": "Unknown", "macAddress": "00:A0:50:39:7A:02"}
    rq = VS.process_vitals(pk)
    check((rq.get("sqi") or {}).get("v7_quality") == "GOOD",
          f"cut-short BerryMed packet of 2160 samples is still read at 200 Hz (q={(rq.get('sqi') or {}).get('v7_quality')})")

    # ---- 9b. NISO204 is not processed at all: no output, no device lock ----------------------
    adm204 = "ADM_TEST_NISO204"
    p204 = {"admissionId": adm204, "facilityId": FAC, "epochTime": int((t + 5) * 1000),
            "device": {"deviceName": "NISO204", "deviceType": "BP_SPO2"},
            "spo2": {"spo2": 97, "pulseRate": 80, "spo2Error": 0, "prError": 0},
            "pleth": {"plethWave": list(eps[0])[:1805]}}
    r204 = VS.process_vitals(p204)
    check(r204 is None and VS._primary_read(adm204) is None,
          "NISO204 packet: not processed, nothing published, no primary-device lock")

    # ---- 8. output contract: input packet preserved, display, error_code, integer estimates --
    allr += [r_flat, r_noise]
    check(all(isinstance(x.get("display"), bool) for x in allr), "every result carries a display flag")
    check(all(x["display"] == (x["status"] in ("success", "alert")) for x in allr),
          "display=true exactly for success/alert (CALIBRATING included), false for everything else")
    check(all("error_code" in x for x in allr), "every result carries error_code")
    check(all(x["error_code"] is None for x in allr if x["display"]), "success/alert have error_code null")
    check(all(x["error_code"] for x in allr if x["status"] in ("error", "poor_signal")),
          "every error / poor_signal result has an error_code")
    shown = [x for x in allr if x["display"]]
    hidden = [x for x in allr if not x["display"]]
    check(len(shown) > 0 and all(all(isinstance(x["bp"].get(k), int) and x["bp"][k] > 0
                                     for k in ("estimated_sbp", "estimated_dbp", "estimated_map")) for x in shown),
          "displayed payloads carry integer bp.estimated_sbp/dbp/map > 0")
    check(all(x["bp"]["estimated_map"] == int(round((x["bp"]["estimated_sbp"] + 2 * x["bp"]["estimated_dbp"]) / 3))
              for x in shown), "estimated_map = (sbp + 2*dbp) / 3")
    check(not any(k.startswith("estimated_") and v is not None for x in hidden for k, v in (x.get("bp") or {}).items()),
          "no hidden payload carries a lowercase bp.estimated_* value (null only)")
    acc_vals = [x for x in hidden if x["status"] == "accumulating" and "Estimated_sbp" in (x.get("bp") or {})]
    check(len(acc_vals) > 0 and all(all(isinstance(x["bp"].get(k), int) and x["bp"][k] > 0
                                        for k in ("Estimated_sbp", "Estimated_dbp", "Estimated_map")) for x in acc_vals),
          f"accumulating values arrive as integer bp.Estimated_sbp/dbp/map ({len(acc_vals)} seen)")
    check(not any(k.lower().startswith("estimated_") and v is not None
                  for x in hidden if x["status"] != "accumulating" for k, v in (x.get("bp") or {}).items()),
          "ignored / poor_signal / error carry no BP value")
    check({"ignored", "poor_signal", "accumulating"} <= {x["status"] for x in hidden},
          "ignored, poor_signal and accumulating results are all tagged display=false")
    check(all(x.get("facilityId") == FAC and x.get("patientId") == "P1" and x.get("seqNum") == 1
              and x["pleth"].get("plethWave") is not None for x in allr if x.get("patientId")),
          "pleth packets keep facilityId, patientId, seqNum and the original pleth block")
    probe = epoch(eps[0], t + 3); probe["extraField"] = {"keep": "me"}; probe["deviceType"] = "RAW"
    rp = VS.process_vitals(probe)
    check(rp.get("extraField") == {"keep": "me"} and rp.get("deviceType") == "RAW",
          "unknown input fields pass through and input values are not overwritten")
    rc = VS.process_vitals({**cuff(118, 76, t + 4), "admissionId": "ADM_TEST_CUFF_FIELDS", "patientId": "P9"})
    check(rc.get("facilityId") == FAC and rc.get("patientId") == "P9" and rc["bp"] == {"BPSYS": 118, "BPDIA": 76, "BP_ERROR": 0}
          and rc["display"] is False and rc["error_code"] is None,
          "cuff packets keep facilityId and the input bp block unchanged")
    # A cuff packet is used ONLY when it carries a BP reading (2026-12-16): no reading, a device error
    # or the error sentinel -> nothing processed, NO payload (None), reference unchanged.
    rh = VS.process_vitals({**cuff(118, 76, t + 5), "admissionId": "ADM_TEST_CUFF_FIELDS",
                            "bp": {"BPSYS": 118, "BPDIA": 76, "BP_ERROR": 3}})
    check(rh is None and VS._ref_read("ADM_TEST_CUFF_FIELDS")["sbp"] == 118,
          "cuff hardware error (BP_ERROR) -> no payload, reference unchanged")
    live206 = {"admissionId": "ADM_TEST_CUFF_FIELDS", "facilityId": FAC, "epochTime": t + 6,
               "device": {"deviceName": "NISO206"}}
    no_bp = [
        {**live206, "bp": {"bpSystolic": None, "bpDiastolic": None, "bpError": None, "bpErrorMsg": None}},  # streaming packet
        {**live206, "bp": {"bpSystolic": 131, "bpDiastolic": 84, "bpError": 1, "bpErrorMsg": "BP_CUFF_LOOSE"}},  # live device error
        {**live206, "bp": {"bpSystolic": 511, "bpDiastolic": 255, "bpError": 0, "bpErrorMsg": "No error"}},  # error sentinel
        {**live206, "bp": {"bpSystolic": 0, "bpDiastolic": 0, "bpError": 0}},                                # 0/0
        {**live206, "bp": {"bpSystolic": 120, "bpDiastolic": None, "bpError": 0}},                           # half a reading
    ]
    check(all(VS.process_vitals(dict(x)) is None for x in no_bp) and VS._ref_read("ADM_TEST_CUFF_FIELDS")["sbp"] == 118,
          "NISO206 without a BP reading (null / device error / 511-255 / 0-0 / half) -> no payload, reference unchanged")
    r206 = VS.process_vitals({**live206, "epochTime": t + 7,
                              "bp": {"bpSystolic": 131, "bpDiastolic": 84, "bpError": 0, "bpErrorMsg": "No error"}})
    check(r206 is not None and r206["status"] == "ignored" and r206["error_code"] is None
          and VS._ref_read("ADM_TEST_CUFF_FIELDS")["sbp"] == 131,
          "NISO206 with a BP reading (bpError 0) -> payload sent, becomes the reference")
    _orig_lo = VS._EST_SBP_RANGE
    VS._EST_SBP_RANGE = (500.0, 600.0)                      # force every estimate out of range
    try:
        bad = [VS.process_vitals(epoch(eps[i % len(eps)], t + 6 + i)) for i in range(2)]
    finally:
        VS._EST_SBP_RANGE = _orig_lo
    check(not any(x["display"] or any(k.lower().startswith("estimated_") and v is not None
                                      for k, v in (x.get("bp") or {}).items()) for x in bad),
          "an out-of-range estimate is never published as an estimate")

    # ---- 10. null on poor/flat signal, any error, or a device SpO2 / PR error ---------------
    def nulled(x):
        bp, sp = x.get("bp") or {}, x.get("spo2") or {}
        return (all(k in bp and bp[k] is None for k in ("estimated_sbp", "estimated_dbp", "estimated_map"))
                and not any(k in sp and sp[k] is not None for k in ("spo2", "SPO2", "pulseRate", "PR"))
                and x["display"] is False)
    check(nulled(r_flat) and r_flat["spo2"].get("SPO2", 1) is None and r_flat["spo2"].get("PR", 1) is None
          and r_flat["spo2"]["PR_ALL"] == [72] * 10,
          "flat signal: SPO2, PR and estimated_sbp/dbp/map sent as null (PR_ALL untouched)")
    check(nulled(r_noise), "poor signal: SpO2, PR and estimated BP sent as null")
    mongo_ok = {"spo2": 98, "pulseRate": 71, "pi": 3.2, "spo2Error": 0, "spo2ErrorMsg": "SPO2_VALID", "prAllData": [71] * 5}
    pk = epoch(eps[1], t + 9); pk["admissionId"] = "ADM_TEST_DEVERR"; pk["spo2"] = dict(mongo_ok)
    r_ok = VS.process_vitals(pk)
    check(r_ok["spo2"]["spo2"] == 98 and r_ok["spo2"]["pulseRate"] == 71,
          "valid device SpO2/PR (SPO2_VALID) pass through unchanged")
    for label, extra, code in (("PR_INVALID_DATA", {"prErrorMsg": "PR_INVALID_DATA"}, "PR_INVALID"),
                               ("SPO2_UNKNOWN_ERROR", {"spo2ErrorMsg": "SPO2_UNKNOWN_ERROR"}, "SPO2_INVALID"),
                               ("spo2Error=2", {"spo2Error": 2}, "SPO2_INVALID")):
        pk = epoch(eps[1], t + 10); pk["admissionId"] = "ADM_TEST_DEVERR"
        pk["spo2"] = {**mongo_ok, **extra}
        rx = VS.process_vitals(pk)
        check(nulled(rx) and rx["spo2"]["spo2"] is None and rx["spo2"]["pulseRate"] is None
              and (rx["error_code"] == code or rx["status"] in ("poor_signal", "error", "ignored")),
              f"device {label}: spo2, pulseRate and estimated BP null (error_code={rx['error_code']})")
    dropped = {k: v for k, v in mongo_ok.items() if k not in ("spo2", "pulseRate")}
    pk = epoch(eps[1], t + 11); pk["admissionId"] = "ADM_TEST_DEVERR"
    pk["spo2"] = {**dropped, "spo2ErrorMsg": "SPO2_UNKNOWN_ERROR", "prErrorMsg": "PR_INVALID_DATA"}
    rx = VS.process_vitals(pk)
    check(rx["spo2"].get("spo2", 1) is None and rx["spo2"].get("pulseRate", 1) is None and nulled(rx),
          "device that DROPPED spo2/pulseRate on error: keys sent as null instead of missing")
    shown_ok = VS._null_on_error({"status": "success", "display": True, "error_code": None, "message": "m",
                                  "bp": {"estimated_sbp": 120, "estimated_dbp": 80, "estimated_map": 93},
                                  "spo2": {**mongo_ok, "prErrorMsg": "PR_INVALID_DATA"}})
    check(nulled(shown_ok) and shown_ok["error_code"] == "PR_INVALID" and shown_ok["status"] == "success",
          "a 15-min success packet with a device PR error: estimated BP null, display false, error_code PR_INVALID")

    # ---- 6. forced alert: +20 mmHg delta from a fresh cuff --------------------------------
    class _Plus:
        def __init__(self, v): self.v = v
        def predict(self, X): return np.full(len(X), self.v)
    real_ms, real_md = VS.v7_engine._ms, VS.v7_engine._md
    VS.v7_engine._ms, VS.v7_engine._md = _Plus(20.0), _Plus(2.0)
    try:
        t += 180
        VS.process_vitals(cuff(110, 70, t))                    # new cuff -> anchor rebuild
        st = VS.v7_engine.load_state(ADM)
        # the reference is only seen by v7 on the next pleth epoch
        seq = []
        first_after = None
        for i in range(40):                                    # 2 hours
            t += 180
            r = VS.process_vitals(epoch(eps[(i + 7) % len(eps)], t))
            first_after = first_after or r
            seq.append((r["status"], r.get("alert", ""), r.get("confidence", ""),
                        bool((r.get("window") or {}).get("early")), r.get("bp") or {}))
        st = VS.v7_engine.load_state(ADM)
        check(st["anchor_s"] == 110.0 and st["anchor_f"] is not None, "new cuff rebuilt the anchor at 110/70")
        check(first_after.get("confidence") == "CALIBRATING" and first_after["bp"]["estimated_sbp"] == 110
              and first_after["bp"]["estimated_dbp"] == 70, "a new cuff restarts CALIBRATING with the new cuff 110/70")
        early_after = [s for s in seq if s[3]]
        check(len(early_after) == 1 and early_after[0][0] == "success" and early_after[0][1] == "",
              "new cuff: one early value, no alert even with a +20 mmHg delta")
        pubs = [s[:3] for s in seq if s[0] in ("success", "alert") and s[2] != "CALIBRATING" and not s[3]]
        print("  published after new cuff:", pubs)
        first_alert = next((i for i, s in enumerate(pubs) if s[0] == "alert"), None)
        check(first_alert is not None, "a sustained +20 mmHg delta raises an alert")
        # prototype rule: the alert needs run >= 2 (established) AND two consecutive breaching
        # slots, so the earliest it can fire is the SECOND counted slot; the first is LOW, no alert
        check(first_alert == 1 and pubs[0][0] == "success" and pubs[0][2] == "LOW",
              "first slot LOW with no alert; alert fires on the second consecutive breaching slot")
        check(first_alert is not None and all(s[0] == "alert" for s in pubs[first_alert:]),
              "alert stays latched on every following slot")
        al = [s[4] for s in seq if s[0] == "alert"]
        check(bool(al) and al[0].get("pleth_change_sbp") == 20 and al[0].get("alert_direction") == "up"
              and al[0].get("last_cuff_sbp") == 110 and al[0].get("reference_updated") is True,
              "alert payload: pleth change +20 since the last cuff 110/70, direction up, cuff became the reference")
        # ---- 10. smoothing: shown = anchor + 0.5 * (EMA - anchor); the alert reads the raw median
        shown = [s[4] for s in seq if s[0] in ("success", "alert") and s[2] != "CALIBRATING"]
        check(bool(shown) and all(b.get("estimated_sbp") == 120 and b.get("estimated_dbp") == 71 for b in shown),
              "smoothing: a steady +20/+2 v7 change is shown as half of it (120/71 on cuff 110/70)")
        E7.SMOOTH = False
        try:
            t += 180
            r_raw = None
            for i in range(6):
                t += 300
                r = VS.process_vitals(epoch(eps[(i + 3) % len(eps)], t))
                r_raw = r if r["status"] in ("success", "alert") else r_raw
            check(r_raw is not None and r_raw["bp"]["estimated_sbp"] == 130 and r_raw["bp"]["estimated_dbp"] == 72,
                  "V7_SMOOTH=off: the raw slot median 130/72 is published")
        finally:
            E7.SMOOTH = True
        # ---- 5a. a device re-send of the SAME value (new epochTime) is not a new cuff ------
        anchor_key_before = VS.v7_engine.load_state(ADM)["anchor_key"]
        t += 60
        r_dup = VS.process_vitals(cuff(111, 71, t))           # within 5 mmHg of 110/70
        t += 60
        r_zero = VS.process_vitals(cuff(0, 0, t))             # "no reading" from the monitor
        t += 60
        VS.process_vitals(epoch(eps[1], t))
        st = VS.v7_engine.load_state(ADM)
        check(r_dup["status"] == "ignored" and "Duplicate" in r_dup["message"] and r_zero is None
              and VS._ref_read(ADM)["sbp"] == 110 and st["anchor_key"] == anchor_key_before
              and st["anchor_f"] is not None and st["alert"],
              "same-value re-send and 0/0 (no payload) keep the reference, the anchor and the alert")
        # ---- 5b. a cuff WITHIN +-15/+-10 of the anchor: anchor kept, alert retired ----------
        # 118/76 vs anchor 110/70 = +8/+6: a real new value (passes the 5 mmHg duplicate filter)
        # but inside the re-anchor range -> no rebuild, no CALIBRATING, values keep flowing
        st0 = VS.v7_engine.load_state(ADM)
        t += 180
        VS.process_vitals(cuff(118, 76, t))
        t += 180
        r_in = VS.process_vitals(epoch(eps[2], t))
        st = VS.v7_engine.load_state(ADM)
        check(st["anchor_s"] == 110.0 and st["anchor_d"] == 70.0 and st["anchor_key"] == st0["anchor_key"]
              and st["anchor_f"] is not None and st["anchor_f"] == st0["anchor_f"]
              and st["run"] >= st0["run"] > 0,
              "cuff 118/76 within +-15/+-10 of anchor 110/70: anchor, baseline and run kept")
        check(st["alert"] == "" and r_in.get("confidence") != "CALIBRATING" and r_in["status"] != "accumulating"
              or (st["alert"] == "" and r_in["status"] == "accumulating" and r_in.get("bp", {}).get("Estimated_sbp") is not None),
              "within-range cuff retires the alert and v7 keeps producing values (no re-calibration)")
        check((st.get("last_cuff") or {}).get("sbp") == 118.0 and (st.get("last_cuff") or {}).get("anchored") is False,
              "within-range cuff is recorded as the last cuff, not anchored")
        # ---- 5b'. after a within-range cuff the alert measures the change SINCE that cuff -----
        # the steady +20 drift that the 118/76 cuff answered must not re-raise the alert 30 min later
        rz = []
        for i in range(12):
            t += 180
            rz.append(VS.process_vitals(epoch(eps[(i + 5) % len(eps)], t)))
        pub_rz = [x for x in rz if x["status"] in ("success", "alert")]
        check(bool(pub_rz) and all(x["status"] == "success" and x["alert"] == "" for x in pub_rz)
              and pub_rz[-1]["bp"]["last_cuff_sbp"] == 118 and pub_rz[-1]["bp"]["reference_sbp"] == 110
              and pub_rz[-1]["bp"]["reference_updated"] is False and abs(pub_rz[-1]["bp"]["pleth_change_sbp"]) <= 1,
              "after a within-range cuff the old +20 drift does not re-raise the alert; payload: last cuff 118, reference 110")
        E7.ALERT_REZERO = False
        try:
            t += 180
            VS.process_vitals(cuff(124, 78, t))                # within range of 110/70 again (+14/+8)
            rz = []
            for i in range(12):
                t += 180
                rz.append(VS.process_vitals(epoch(eps[(i + 5) % len(eps)], t)))
            check(any(x["status"] == "alert" for x in rz),
                  "V7_ALERT_REZERO=off: the same drift re-raises the alert after a within-range cuff (old behaviour)")
        finally:
            E7.ALERT_REZERO = True
        # a MANUAL entry inside the range follows the same rule
        t += 180
        VS.process_vitals(cuff(112, 72, t, manual=True))
        t += 180
        VS.process_vitals(epoch(eps[3], t))
        st = VS.v7_engine.load_state(ADM)
        check(st["anchor_s"] == 110.0 and st["anchor_f"] is not None,
              "manual cuff 112/72 within range: anchor kept at 110/70")
        # an OLDER cuff replayed after the held one is rejected (forward-only guard)
        t += 60
        VS.process_vitals(cuff(150, 95, t - 900))
        t += 60
        VS.process_vitals(epoch(eps[4], t))
        st = VS.v7_engine.load_state(ADM)
        check(st["anchor_s"] == 110.0, "a replayed cuff older than the newest cuff seen cannot become the anchor")
        # ---- 5. a cuff OUTSIDE the range re-anchors and clears the latch ----------------
        t += 180
        VS.process_vitals(cuff(125, 82, t))
        t += 180
        r = VS.process_vitals(epoch(eps[0], t))
        st = VS.v7_engine.load_state(ADM)
        check(st["alert"] == "" and st["anchor_f"] is None and r.get("confidence") == "CALIBRATING"
              and r.get("alert") == "" and r["bp"]["estimated_sbp"] == 125,
              "new cuff clears the alert and starts re-calibration (CALIBRATING 125, no alert)")
    finally:
        VS.v7_engine._ms, VS.v7_engine._md = real_ms, real_md

    # ---- 7b. V7_CAL_PUBLISH=0 -> the old behaviour, nothing until the first 15-min value ----
    E7.CAL_PUBLISH = False
    try:
        t += 180
        VS.process_vitals(cuff(125, 82, t))
        offs = []
        for i in range(8):
            t += 180
            offs.append(VS.process_vitals(epoch(eps[i], t)))
        check(not any(o.get("confidence") == "CALIBRATING" for o in offs)
              and offs[0]["status"] == "accumulating", "V7_CAL_PUBLISH=0: no CALIBRATING payloads")
    finally:
        E7.CAL_PUBLISH = True
    E7.CAL_PUBLISH = CAL_DEFAULT

    # ---- 11. change check: "BP may have changed - take a cuff" -----------------------------
    phase = {"v": "base", "i": 0}

    def _fake_pick(f, names):
        phase["i"] += 1
        j = (phase["i"] % 3 - 1) * 0.01
        if phase["v"] == "base":
            return [0.0 + j, -0.5 + j, 80.0 + 100 * j]
        return [0.4, -0.1, 92.0]            # every signal far past its noise, the "BP up" way

    def _run_change(sbp, dbp):
        nonlocal t
        phase["v"] = "base"
        t += 180
        VS.process_vitals(cuff(sbp, dbp, t))
        outs = []
        for i in range(30):                 # 90 min: anchor, then several closed slots
            if i == 8:
                phase["v"] = "moved"
            t += 180
            outs.append(VS.process_vitals(epoch(eps[i % len(eps)], t)))
        return [o for o in outs if o.get("change_check")]

    real_pick = E7.C.pick
    E7.C.pick = _fake_pick
    try:
        cc = _run_change(140, 90)           # a believable move: 160/100 -> 110/70 would be a CHECK_CUFF jump
        check(bool(cc) and cc[0]["change_check"]["mode"] == "shadow" and cc[0]["change_check"]["suspected"] is False,
              "change check: reported on closed slots, shadow mode, quiet while the signals are at baseline")
        up = [o for o in cc if o["change_check"]["suspected"]]
        check(bool(up) and up[0]["change_check"]["direction"] == "up"
              and "take a manual cuff" in (up[0]["change_check"]["message"] or ""),
              "change check: signals past the threshold in 2 slots -> suspected, direction up, 'take a manual cuff'")
        check(all(o.get("alert") != "BP_MAY_HAVE_CHANGED" for o in cc),
              "shadow mode: the change check never drives the published alert")
        E7.C.MODE = "live"
        cc = _run_change(110, 70)
        up = [o for o in cc if o["change_check"]["suspected"]]
        check(bool(up) and up[0]["status"] == "alert" and up[0]["alert"] == "BP_MAY_HAVE_CHANGED"
              and "take a manual cuff" in up[0]["message"],
              "live mode: a raised change check is published as status alert BP_MAY_HAVE_CHANGED")
        phase["v"] = "base"
        t += 60
        VS.process_vitals(cuff(118, 76, t))           # within range: anchor kept, check retired
        t += 60
        VS.process_vitals(epoch(eps[2], t))           # v7 sees the cuff on the next pleth epoch
        st = VS.v7_engine.load_state(ADM)
        check(st["chg"] == "" and st["anchor_s"] == 110.0, "a new cuff (even within range) retires the change check")
    finally:
        E7.C.pick = real_pick
        E7.C.MODE = "shadow"

    # ---- 12. cuff check: impossible cuffs rejected, unusual ones flagged CHECK_CUFF -----------
    H, T0 = 3600, 1786353480               # real epoch seconds: an unknown cuff time is treated as recent
    cc = VS._cuff_check
    check(cc(82, 80, 1000, {})[0] == "reject" and cc(120, 125, 1000, {})[0] == "reject"
          and cc(55, 30, 1000, {})[0] == "reject", "cuff check: 82/80, 120/125 and 55/30 are rejected")
    tr = {"sbp": 126, "dbp": 71, "timestamp": T0, "check": None, "trusted": {"sbp": 126, "dbp": 71, "ts": T0}}
    v, why = cc(174, 99, T0 + 4.9 * H, tr)
    check(v == "suspect" and "+48/+28" in why, "cuff check: 174/99 4.9 h after 126/71 is suspect (the CIMS bad cuff)")
    bad = {"sbp": 174, "dbp": 99, "timestamp": T0 + 4.9 * H, "check": why, "trusted": {"sbp": 126, "dbp": 71, "ts": T0}}
    check(cc(99, 52, T0 + 7.7 * H, bad) == (None, None), "cuff check: the correction 99/52 after the bad 174/99 is trusted")
    check(cc(170, 97, T0 + 5.2 * H, bad) == (None, None), "cuff check: 170/97 confirms the suspect 174/99")
    check(cc(174, 99, T0 + 30 * H, tr) == (None, None), "cuff check: the same jump more than 6 h later is not flagged")
    check(cc(200, 120, 1000, {})[0] == "suspect" and cc(122, 78, 1000, {}) == (None, None),
          "cuff check: a first cuff of 200/120 is suspect, 122/78 is not")
    check(cc(170, 100, T0 + 4 * H, {"sbp": 120, "dbp": 70, "timestamp": T0})[0] == "suspect",
          "cuff check: a reference stored before the check (no 'trusted') counts as trusted")
    ref_before = VS._ref_read(ADM)
    t += 600
    r = VS.process_vitals(cuff(82, 80, t))
    check(r["status"] == "error" and r["error_code"] == "CUFF_IMPLAUSIBLE" and r["alert"] == "CHECK_CUFF"
          and VS._ref_read(ADM)["sbp"] == ref_before["sbp"], "cuff 82/80: rejected with CHECK_CUFF, reference unchanged")
    t += 60
    r = VS.process_vitals(cuff(ref_before["sbp"] + 52, ref_before["dbp"] + 24, t))
    check(r["status"] == "ignored" and r["error_code"] == "CUFF_CHECK" and r["alert"] == "CHECK_CUFF"
          and VS._ref_read(ADM)["check"], "a +52 mmHg jump is taken as the reference but flagged CHECK_CUFF")
    outs = []
    for i in range(30):
        t += 180
        outs.append(VS.process_vitals(epoch(eps[i % len(eps)], t)))
    pub = [o for o in outs if o["status"] in ("success", "alert")]
    check(bool(pub) and all(o["status"] == "alert" and o["alert"] == "CHECK_CUFF" and o["cuff_check"]["suspect"]
                            and "re-take a manual cuff" in o["message"] for o in pub),
          "every value published on a suspect cuff carries status alert CHECK_CUFF")
    t += 60
    VS.process_vitals(cuff(ref_before["sbp"] + 50, ref_before["dbp"] + 22, t, manual=True))
    outs = []
    for i in range(30):
        t += 180
        outs.append(VS.process_vitals(epoch(eps[i % len(eps)], t)))
    pub = [o for o in outs if o["status"] in ("success", "alert")]
    check(not VS._ref_read(ADM)["check"] and bool(pub) and not any(o["alert"] == "CHECK_CUFF" or "cuff_check" in o for o in pub),
          "a confirming manual cuff clears CHECK_CUFF")

    # ---- 13. probe shift: a held x4 jump in perfusion index is detected (shadow) / corrected (on)
    class _DS(object):
        def __init__(self): self.d = {}
        def get(self, k): return self.d.get(k)
        def setex(self, k, ttl, v): self.d[k] = v
        def delete(self, k): self.d.pop(k, None)

    def _boost(x, g=4.0):                     # same pulse shape, x4 pulse amplitude -> log PI +1.39
        a = np.asarray(x, float)
        return list(a.mean() + g * (a - a.mean()))

    def _ps_run(mode, post_n):
        E7.PROBE_SHIFT = mode
        eng = E7.V7Engine(_DS())
        tt, evs = 1790000000.0, []
        for i in range(9):                    # cuff, 6 anchor epochs, 3 scored epochs
            tt += 180
            eng.score_epoch("PS", eps[i], 200.0, tt, 120, 80, 1790000000.0)
        st0 = eng.load_state("PS")
        for i in range(post_n):
            tt += 180
            evs.append(eng.score_epoch("PS", _boost(eps[9 + i]), 200.0, tt, 120, 80, 1790000000.0).get("probe_shift"))
        tt += 180
        evs.append(eng.score_epoch("PS", eps[12], 200.0, tt, 120, 80, 1790000000.0).get("probe_shift"))
        return st0, eng.load_state("PS"), evs
    try:
        st0, st1, evs = _ps_run("shadow", 2)
        check(evs[:2] == ["pending", "confirmed"] and st1["ps_n"] == 1 and st1["anchor_f"] == st0["anchor_f"],
              "probe shift shadow: a held x4 PI jump is detected, the anchor is untouched")
        st0, st1, evs = _ps_run("on", 2)
        pre = np.median(np.asarray([p[1] for p in st0["ps_pre"]], float), 0)
        post = np.median(np.asarray([E7.np.where(np.isnan(v), VS.v7_engine._feat_med, v) for v in
                                     [np.asarray(E7.V.features_from_epoch(_boost(eps[9 + i]), fs_in=200.0)[0], float)
                                      [VS.v7_engine._cols] for i in range(2)]], float), 0)
        moved = np.asarray(st1["anchor_f"], float) - np.asarray(st0["anchor_f"], float)
        check(evs[:2] == ["pending", "confirmed"] and np.allclose(moved, post - pre, atol=1e-6),
              "probe shift on: the anchor features move by the step (median after - median before)")
        st0, st1, evs = _ps_run("on", 1)
        check(evs[:2] == ["pending", "transient"] and st1["anchor_f"] == st0["anchor_f"] and st1["ps_n"] == 0,
              "probe shift: a one-epoch jump that does not hold is transient and changes nothing")
    finally:
        E7.PROBE_SHIFT = "shadow"

    # ---- 14. patient prior: pull toward the patient's mean cuff, capped and guarded ----------
    pr = E7.V7Engine._prior
    st = {"anchor_s": 150.0, "anchor_d": 90.0, "cuff_hist": [[110.0, 70.0], [150.0, 90.0]]}
    check(pr(st) == [0.0, 0.0], "patient prior is off by default (V7_PATIENT_PRIOR=0)")
    E7.PATIENT_PRIOR = 0.5
    try:
        st = {"anchor_s": 130.0, "anchor_d": 80.0, "cuff_hist": [[110.0, 70.0], [130.0, 80.0]]}
        check(pr(st) == [-5.0, -2.5], "patient prior 0.5: cuff 130/80, patient mean 120/75 -> pull -5/-2.5")
        st = {"anchor_s": 135.0, "anchor_d": 80.0, "cuff_hist": [[95.0, 60.0], [135.0, 80.0]]}
        check(pr(st) == [-10.0, -5.0], "patient prior: pull capped at 10 mmHg")
        st = {"anchor_s": 150.0, "anchor_d": 90.0, "cuff_hist": [[110.0, 70.0], [150.0, 90.0]]}
        check(pr(st) == [0.0, 0.0], "patient prior never pulls a reading >= 140 down")
        st = {"anchor_s": 120.0, "anchor_d": 80.0, "cuff_hist": [[120.0, 80.0]]}
        check(pr(st) == [0.0, 0.0], "patient prior needs at least 2 cuffs")
    finally:
        E7.PATIENT_PRIOR = 0.0

    # ---- 15. engine fixes (2026-12-10): anchor window, silence, breach chain, model stamp, rate check
    T15 = 1791000000.0
    flat = [500.0] * 3600
    eng = E7.V7Engine(_DS())
    tt = T15
    for i in range(2):                          # 2 good epochs, then an hour of flat signal
        tt += 180
        eng.score_epoch("AW", eps[i], 200.0, tt, 120, 80, T15)
    while tt < T15 + E7.ANCHOR_MAX_SEC + 400:
        tt += 180
        r = eng.score_epoch("AW", flat, 200.0, tt, 120, 80, T15)
    tt += 180
    r = eng.score_epoch("AW", eps[3], 200.0, tt, 120, 80, T15)
    st = eng.load_state("AW")
    check(st["anchor_fail"] and st["anchor_f"] is None and r["state"] == "no anchor",
          "anchor window: 2 good epochs in the hour after the cuff -> no anchor until the next cuff")
    tt += 180
    eng.score_epoch("AW", eps[4], 200.0, tt, 130, 85, tt - 10)
    st = eng.load_state("AW")
    check(not st["anchor_fail"] and st["anchor_s"] == 130.0, "a new cuff re-opens the anchor window")

    eng = E7.V7Engine(_DS()); tt = T15
    for i in range(3):
        tt += 180
        eng.score_epoch("AL", eps[i], 200.0, tt, 120, 80, T15)
    while tt < T15 + E7.ANCHOR_MAX_SEC + 400:
        tt += 180
        eng.score_epoch("AL", flat, 200.0, tt, 120, 80, T15)
    tt += 180
    r = eng.score_epoch("AL", eps[4], 200.0, tt, 120, 80, T15)
    st = eng.load_state("AL")
    check(st["anchor_f"] is not None and r["state"] == "calibrating",
          "anchor window: 3 good epochs before the hour ran out -> anchor built from those 3")

    eng = E7.V7Engine(_DS()); tt = T15
    for i in range(9):                          # anchor + an open slot
        tt += 180
        eng.score_epoch("SI", eps[i], 200.0, tt, 120, 80, T15)
    st = eng.load_state("SI")
    k_open = st["win_key"]
    for _ in range(40):                          # 2 h of flat packets
        tt += 180
        eng.score_epoch("SI", flat, 200.0, tt, 120, 80, T15)
    tt += 180
    r = eng.score_epoch("SI", eps[10], 200.0, tt, 120, 80, T15)
    check(k_open is not None and r["window"] is None and eng.load_state("SI")["win_key"] != k_open,
          "silence: an open slot followed by 2 h of flat packets is discarded, not published late")

    s15 = E7._fresh_state(); s15.update(anchor_s=120.0, anchor_d=80.0, hot_run=1, run=3, win=[], win_epochs=4, win_key=5)
    eng._finalise_window(s15)
    check(s15["hot_run"] == 0, "a dropped slot (too few good epochs) breaks the consecutive-breach chain")

    eng = E7.V7Engine(_DS()); tt = T15
    for i in range(9):
        tt += 180
        eng.score_epoch("SK", eps[i], 200.0, tt, 120, 80, T15)
    st = eng.load_state("SK"); st["hot_run"] = 1; eng.save_state("SK", st)
    tt = (int(tt) // E7.WINDOW_SEC + 3) * E7.WINDOW_SEC + 10      # two wall-clock slots with no epoch
    eng.score_epoch("SK", eps[10], 200.0, tt, 120, 80, T15)
    check(eng.load_state("SK")["hot_run"] == 0, "skipped wall-clock slots break the consecutive-breach chain")

    ds = _DS(); eng = E7.V7Engine(ds); tt = T15
    for i in range(8):
        tt += 180
        eng.score_epoch("MS", eps[i], 200.0, tt, 120, 80, T15)
    raw = json.loads(ds.d["v7:MS"]); raw["model_id"] = "v7.0.0|bpv4.0|16"; ds.d["v7:MS"] = json.dumps(raw)
    st = eng.load_state("MS")
    check(st["anchor_f"] is None and st["anchor_s"] == 120.0 and st["model_id"] == eng.model_id,
          "state from another model/feature version: anchor rebuilt, cuff kept")

    eng = E7.V7Engine(_DS()); tt = T15
    for i in range(7):
        tt += 180
        eng.score_epoch("RC", eps[i], 200.0, tt, 120, 80, T15, pr=_pleth_hr(eps[i]))
    tt += 180
    hr8 = _pleth_hr(eps[8])
    r = eng.score_epoch("RC", eps[8], 200.0, tt, 120, 80, T15, pr=hr8 / 1.67)
    check(r["quality"] == "RATE_MISMATCH" and not r["good"],
          "rate check: pleth HR 1.67x the device PR (120 Hz read as 200 Hz) -> epoch not scored")
    tt += 180
    r = eng.score_epoch("RC", eps[8], 200.0, tt, 120, 80, T15, pr=hr8)
    check(r["quality"] == "GOOD", "rate check: pleth HR matching the device PR -> scored")
    tt += 180
    r = eng.score_epoch("RC", eps[9], 120.0, tt, 120, 80, T15)
    check(r["quality"] == "RATE_MISMATCH", "rate check: an epoch at a different rate from the anchor's -> not scored")
    r = VS.process_vitals(epoch(eps[5], T15 + 99999, pr=int(_pleth_hr(eps[5]) * 1.67)))
    check(r["status"] == "poor_signal" and r["error_code"] == "RATE_MISMATCH",
          "pipeline: a NISO101 packet whose PR disagrees with its pleth HR -> poor_signal RATE_MISMATCH")

    # ---- 16. cuff-history alert: an out-of-line cuff -> RECHECK_CUFF until the next cuff ----------
    A16 = "ADM_TEST_CH"
    check(VS._ch_model is not None and VS._ch_model.version == "ch1.0.0", "cuff-history model ch1.0.0 loaded")
    VS.CH_MODE = "on"
    th = t + 3600
    rs = [VS.process_vitals(cuff(s_, d_, th + i * 3600, adm=A16))
          for i, (s_, d_) in enumerate([(120, 75), (123, 76), (120, 77), (123, 75), (120, 76), (123, 77)])]
    check(all(r["status"] == "ignored" and r.get("alert") != "RECHECK_CUFF" for r in rs),
          "a steady run of cuffs (~120/75) raises no RECHECK_CUFF")
    th += 6 * 3600
    r = VS.process_vitals(cuff(158, 92, th, adm=A16))
    ch = VS._ref_read(A16)["ch"]
    check(r.get("alert") == "RECHECK_CUFF" and r["error_code"] == "CUFF_RECHECK" and ch["alert"]
          and ch["direction"] == "down" and ch["n_history"] == 6 and "158/92" in r["message"],
          "158/92 after six cuffs near 120/75 -> RECHECK_CUFF, likely down, on the cuff response")
    outs = []
    for i in range(30):
        th += 180
        outs.append(VS.process_vitals(epoch(eps[i % len(eps)], th, adm=A16)))
    pub = [o for o in outs if o["status"] in ("success", "alert")]
    check(bool(pub) and all(o["alert"] == "RECHECK_CUFF" and o["status"] == "alert" and o["cuff_history"]["alert"]
                            and "Take a manual cuff" in o["message"] for o in pub),
          "every value published until the next cuff carries RECHECK_CUFF")
    th += 30
    r = VS.process_vitals(cuff(158, 92, th, adm=A16))
    check(r["error_code"] == "CUFF_DUPLICATE" and VS._ref_read(A16)["ch"]["alert"],
          "a monitor re-broadcasting the same 158/92 does not retire the alert")
    th += 30
    r = VS.process_vitals(cuff(158, 92, th, manual=True, adm=A16))
    check(VS._ref_read(A16)["ch"] is None and r.get("alert") != "RECHECK_CUFF",
          "the same reading repeated (a confirming manual cuff) retires the alert")
    th += 3600
    r = VS.process_vitals(cuff(124, 77, th, adm=A16))
    outs = []
    for i in range(30):
        th += 180
        outs.append(VS.process_vitals(epoch(eps[i % len(eps)], th, adm=A16)))
    pub = [o for o in outs if o["status"] in ("success", "alert")]
    check(r.get("alert") != "RECHECK_CUFF" and bool(pub) and not any(o["alert"] == "RECHECK_CUFF" for o in pub)
          and all("cuff_history" in o and not o["cuff_history"]["alert"] for o in pub),
          "a next cuff back at 124/77 clears the alert (cuff_history block still reported)")
    VS.CH_MODE = "shadow"
    th += 3600
    r = VS.process_vitals(cuff(170, 98, th, adm=A16))
    outs = []
    for i in range(30):
        th += 180
        outs.append(VS.process_vitals(epoch(eps[i % len(eps)], th, adm=A16)))
    pub = [o for o in outs if o["status"] in ("success", "alert")]
    check(r.get("alert") != "RECHECK_CUFF" and VS._ref_read(A16)["ch"]["alert"] and bool(pub)
          and not any(o["alert"] == "RECHECK_CUFF" for o in pub) and all(o["cuff_history"]["mode"] == "shadow" for o in pub),
          "shadow: the prediction is stored and reported in cuff_history but never shown as an alert")
    VS.CH_MODE = "off"

    print("\n%d checks failed" % len(fails) if fails else "\nALL CHECKS PASSED")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(run())
