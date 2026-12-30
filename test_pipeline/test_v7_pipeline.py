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
  10b. a BP-only rejection (EPOCH_REJECTED, FLAT_SIGNAL from too few peaks) nulls the estimated BP
       but keeps a device-valid SpO2 / PR; no waveform, poor signal, PI <= 0.5, no validity flag
       and device errors still null them
  10c. NISO101 SpO2 check: outside 50-100 -> null; a sudden or still-searching low is held until
       the next reading confirms it; normal readings and PR untouched; EBP_SPO2_CHECK=off
  12. NISO101 sample rate: real epochs at 120 Hz with a matching PR -> 120 Hz learned after 3 votes;
      genuine 200 Hz stays 200; no PR -> firmware rule; a rate change rebuilds the anchor from the
      same cuff; EBP_NISO101_RATE_AUTO=off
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


def cuff(sbp, dbp, ts, manual=False):
    m = {"admissionId": ADM, "facilityId": FAC, "epochTime": int(ts * 1000),
         "device": {"deviceName": "NISO206", "deviceType": "BP"},
         "bp": {"BPSYS": sbp, "BPDIA": dbp, "BP_ERROR": 0}}
    if manual:
        m["isManual"] = True
    return m


def epoch(samples, ts):
    return {"admissionId": ADM, "facilityId": FAC, "patientId": "P1", "patientName": "Test",
            "epochTime": int(ts * 1000), "seqNum": 1, "seqPart": 1,
            "device": {"deviceName": "NISO101", "deviceType": "BP_SPO2"},
            "spo2": {"SPO2": 98, "PR_ALL": [72] * 10},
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

    # ---- 10b. a BP-only rejection keeps a device-valid SpO2 / PR -------------------------------
    def rejected(code, sp, sqi=None):
        return VS._null_on_error({"status": "poor_signal", "display": False, "error_code": code, "message": "m",
                                  "sqi": sqi or {}, "bp": {"Estimated_sbp": 120, "Estimated_dbp": 80},
                                  "spo2": dict(sp)})

    def bp_null(x):
        bp = x.get("bp") or {}
        return all(bp.get(k) is None for k in ("estimated_sbp", "estimated_dbp", "estimated_map",
                                                 "Estimated_sbp", "Estimated_dbp")) and x["display"] is False
    kept = rejected("EPOCH_REJECTED", mongo_ok)
    check(bp_null(kept) and kept["spo2"]["spo2"] == 98 and kept["spo2"]["pulseRate"] == 71
          and kept["error_code"] == "EPOCH_REJECTED",
          "EPOCH_REJECTED with SPO2_VALID: estimated BP null, SpO2 98 / PR 71 kept")
    live_ok = {"SPO2": 97, "PR": 80, "PR_ALL": [80] * 5, "SPO2_ERROR": 0}
    kl = rejected("EPOCH_REJECTED", live_ok)
    check(kl["spo2"]["SPO2"] == 97 and kl["spo2"]["PR"] == 80, "same for the live-socket spelling (SPO2_ERROR 0)")
    few = rejected("FLAT_SIGNAL", mongo_ok, {"flag": "FLAT_SIGNAL", "flat_reason": "FEW_PEAKS"})
    check(bp_null(few) and few["spo2"]["spo2"] == 98,
          "FLAT_SIGNAL from too few peaks (small movement): SpO2 kept, BP null")
    for label, x in (("FLAT_SIGNAL no waveform", rejected("FLAT_SIGNAL", mongo_ok, {"flat_reason": "NO_WAVEFORM"})),
                     ("FLAT_SIGNAL without a reason", rejected("FLAT_SIGNAL", mongo_ok)),
                     ("POOR_SIGNAL", rejected("POOR_SIGNAL", mongo_ok)),
                     ("EPOCH_REJECTED with PI 0.3", rejected("EPOCH_REJECTED", {**mongo_ok, "pi": 0.3})),
                     ("EPOCH_REJECTED with no device validity flag", rejected("EPOCH_REJECTED", {"spo2": 98, "pulseRate": 71})),
                     ("EPOCH_REJECTED with SPO2_UNKNOWN_ERROR",
                      rejected("EPOCH_REJECTED", {**mongo_ok, "spo2ErrorMsg": "SPO2_UNKNOWN_ERROR"})),
                     ("error status", VS._null_on_error({"status": "error", "error_code": "SIGNAL_TOO_SHORT",
                                                         "display": False, "spo2": dict(mongo_ok)}))):
        check(x["spo2"]["spo2"] is None and x["spo2"]["pulseRate"] is None, f"{label}: SpO2 and PR still null")

    # ---- 10c. NISO101 SpO2 check: impossible values and unconfirmed sudden lows -------------
    def sp_pkt(v, ts, extra=None):
        pk = epoch(eps[1], ts); pk["admissionId"] = "ADM_TEST_SPO2CHK"
        pk["spo2"] = {**mongo_ok, "spo2": v, "spo2Data": [v] * 10, **(extra or {})}
        return VS.process_vitals(pk)
    VS._redis.delete("spo2chk:ADM_TEST_SPO2CHK")
    t0 = t + 1000
    seq = [sp_pkt(v, t0 + 60 * i) for i, v in enumerate((97, 98, 97))]
    check(all(x["spo2"]["spo2"] == v for x, v in zip(seq, (97, 98, 97))), "normal SpO2 is shown unchanged")
    h1 = sp_pkt(84, t0 + 240)
    check(h1["spo2"]["spo2"] is None and h1.get("spo2_check") == "SPO2_UNCONFIRMED_LOW"
          and h1["spo2"]["pulseRate"] == 71, "a sudden low (97 -> 84) is held; PR untouched")
    c1 = sp_pkt(85, t0 + 300)
    check(c1["spo2"]["spo2"] == 85 and "spo2_check" not in c1, "the next reading confirms it (85): shown")
    VS._redis.delete("spo2chk:ADM_TEST_SPO2CHK")
    for i, v in enumerate((96, 97, 96)):
        sp_pkt(v, t0 + 2000 + 60 * i)
    one = sp_pkt(70, t0 + 2180)
    back = sp_pkt(96, t0 + 2240)
    late = sp_pkt(72, t0 + 2300)
    check(one["spo2"]["spo2"] is None and back["spo2"]["spo2"] == 96 and late["spo2"]["spo2"] is None,
          "a one-off false low (96 -> 70 -> 96) is never shown, and does not confirm a later low")
    oor = sp_pkt(127, t0 + 2400)
    check(oor["spo2"]["spo2"] is None and oor.get("spo2_check") == "SPO2_OUT_OF_RANGE", "SpO2 127 -> null, SPO2_OUT_OF_RANGE")
    VS._redis.delete("spo2chk:ADM_TEST_SPO2CHK")
    srch = sp_pkt(88, t0 + 3000, {"spo2Data": [127] * 30 + [88] * 90})
    steady = sp_pkt(88, t0 + 3060)
    check(srch["spo2"]["spo2"] is None and steady["spo2"]["spo2"] == 88,
          "a low while the device is still searching (127 samples) is held, then shown once confirmed")
    VS._redis.delete("spo2chk:ADM_TEST_SPO2CHK")
    first_low = sp_pkt(86, t0 + 4000)
    check(first_low["spo2"]["spo2"] == 86, "a low with no history and no 127 samples is shown at once")
    sh = VS._spo2_check({"status": "success", "display": True, "error_code": None, "epochTime": t0 + 5000,
                         "spo2": {**mongo_ok, "spo2": 140}}, "ADM_TEST_SPO2CHK")
    check(sh["spo2"]["spo2"] is None and sh["error_code"] is None and sh["display"] is True,
          "on a shown BP packet the SpO2 check nulls only SpO2: error_code stays null, BP still displayed")
    VS.SPO2_CHECK = False
    try:
        off = sp_pkt(30, t0 + 6000)
    finally:
        VS.SPO2_CHECK = True
    check(off["spo2"]["spo2"] == 30, "EBP_SPO2_CHECK=off switches the SpO2 check off")

    # ---- 12. NISO101 sample rate learned per patient from the device PR ---------------------
    hrs = [(e, VS._pleth_hr_bpm(e, 200.0)) for e in eps]
    hrs = [(e, h) for e, h in hrs if h and 45 <= h <= 130]

    def rate_pkt(adm, samples, ts, pr):
        pk = epoch(samples, ts); pk["admissionId"] = adm
        pk["spo2"] = {"SPO2": 98, "PR": int(round(pr)), "PR_ALL": [int(round(pr))] * 10} if pr else {"SPO2": 98}
        return pk

    def at120(e1, e2):                       # two real 200 Hz epochs -> one 36 s packet at 120 Hz
        return [int(v) for v in V._resample(np.asarray(e1 + e2, float), int(round(len(e1 + e2) * 120 / 200)))]
    check(len(hrs) >= 8, f"real epochs with a readable pulse rate for the rate tests ({len(hrs)})")
    tr = t + 20000
    for adm in ("ADM_RATE_120", "ADM_RATE_200", "ADM_RATE_NOPR", "ADM_RATE_SWITCH"):
        VS._redis.delete(f"niso101fs:{adm}"); VS.v7_engine.reset(adm)
    hz = [VS._niso101_rate("ADM_RATE_120", at120(hrs[i][0], hrs[i + 1][0]), rate_pkt("ADM_RATE_120", [], 0, hrs[i][1]), 200)
          for i in range(0, 8, 2)]
    st120 = json.loads(VS._redis.get("niso101fs:ADM_RATE_120"))
    check(hz[:2] == [200, 200] and hz[3] == 120 and st120["fs"] == 120 and st120["n120"] >= 3,
          f"120 Hz packets whose pleth HR matches the device PR: learned 120 Hz after 3 votes ({hz}, {st120})")
    hz2 = [VS._niso101_rate("ADM_RATE_200", hrs[i][0], rate_pkt("ADM_RATE_200", [], 0, hrs[i][1]), 200) for i in range(4)]
    st200 = json.loads(VS._redis.get("niso101fs:ADM_RATE_200"))
    check(all(h == 200 for h in hz2) and st200["fs"] == 200 and st200["n120"] == 0,
          f"genuine 200 Hz packets stay at 200 Hz, never voted 120 ({st200})")
    hz3 = [VS._niso101_rate("ADM_RATE_NOPR", at120(hrs[0][0], hrs[1][0]), rate_pkt("ADM_RATE_NOPR", [], 0, None), 200)
           for _ in range(4)]
    check(all(h == 200 for h in hz3) and json.loads(VS._redis.get("niso101fs:ADM_RATE_NOPR"))["fs"] is None,
          "no device PR: no vote, the firmware rule (200 Hz) is kept")
    # a running patient anchored at 200 Hz: once 120 Hz is learned the anchor is rebuilt from the SAME cuff
    s7 = VS.v7_engine.load_state("ADM_RATE_SWITCH")
    s7.update(anchor_key="cuffX", anchor_s=130.0, anchor_d=85.0, anchor_ts=tr, anchor_f=[0.0] * 5, buf=[[1.0]],
              alert="HIGH", run=3)
    VS.v7_engine.save_state("ADM_RATE_SWITCH", s7)
    VS._redis.setex("niso101fs:ADM_RATE_SWITCH", 3600, json.dumps({"n120": 0, "n200": 0, "fs": None, "used": 200}))
    for i in range(0, 8, 2):
        VS._niso101_rate("ADM_RATE_SWITCH", at120(hrs[i][0], hrs[i + 1][0]), rate_pkt("ADM_RATE_SWITCH", [], 0, hrs[i][1]), 200)
    s7 = VS.v7_engine.load_state("ADM_RATE_SWITCH")
    check(s7["anchor_key"] == "cuffX" and s7["anchor_s"] == 130.0 and s7["anchor_f"] is None and s7["buf"] == []
          and s7["alert"] == "" and s7["run"] == 0,
          "rate change 200 -> 120 Hz on a running patient: anchor features rebuilt, same cuff kept, alert cleared")
    r_live = VS.process_vitals(rate_pkt("ADM_RATE_120", at120(hrs[0][0], hrs[1][0]), tr + 60, hrs[0][1]))
    check(r_live is not None and r_live["status"] in ("ignored", "poor_signal", "accumulating"),
          f"a learned-120 Hz patient goes through process_vitals normally ({r_live and r_live['status']})")
    VS.NISO101_RATE_AUTO = False
    try:
        VS._redis.delete("niso101fs:ADM_RATE_OFF")
        VS.process_vitals(rate_pkt("ADM_RATE_OFF", at120(hrs[0][0], hrs[1][0]), tr + 120, hrs[0][1]))
    finally:
        VS.NISO101_RATE_AUTO = True
    check(VS._redis.get("niso101fs:ADM_RATE_OFF") is None, "EBP_NISO101_RATE_AUTO=off: no rate learning")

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
        cc = _run_change(160, 100)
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

    print("\n%d checks failed" % len(fails) if fails else "\nALL CHECKS PASSED")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(run())
