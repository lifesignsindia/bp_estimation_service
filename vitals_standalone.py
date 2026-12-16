import json
import sys
import os
import argparse
import time
import numpy as np
import redis as redis_lib
from scipy import signal
import config as cfg

# Add current directory to path to ensure absolute imports work
script_dir = os.path.dirname(os.path.abspath(__file__))
if script_dir not in sys.path:
    sys.path.append(script_dir)

# ─────────────────────────────────────────────────────────────────────────────
# 1. Imports (Processors and AI)
# ─────────────────────────────────────────────────────────────────────────────
try:
    # Hardware Processors
    from processors.niso101_processor import PPGFilter as BerryMedProcessor
    from processors.niso103_processor import PlethProcessor as CheckmeProcessor
    from processors.niso204_processor import NISO204Processor
    
    # The AI Inference Engine
    from inference_engine import VitalInferenceEngine
except ImportError as e:
    print(f"CRITICAL IMPORT ERROR: {e}")
    print("Ensure your 'processors' folder has an __init__.py and the AI files are present.")
    sys.exit(1)

# ─── Legacy AI Engine — Hb / glucose ONLY (BP is v7, see below) ───────────────
print("[AI]   Loading legacy Hb/glucose models into memory...")
sys.stdout.flush()
try:
    ai_engine = VitalInferenceEngine()
    print("[AI]   AI Engine Ready.")
    sys.stdout.flush()
except Exception as e:
    print(f"[AI]   FATAL: AI Engine failed to load — {e}")
    sys.stdout.flush()
    sys.exit(1)

# ─── Processors ──────────────────────────────────────────────────────────────
print("[AI]   Initializing device processors...")
sys.stdout.flush()
PROCESSORS = {
    "BERRYMED": BerryMedProcessor(fs=200, lowcut=0.5, highcut=8.0, order=4),
    "CHECKME":  CheckmeProcessor(fs=125),
    "NISO204":  NISO204Processor(kernel_size=5)
}
print("[AI]   Processors ready.")
sys.stdout.flush()

# Constants
DEVICE_NISO204  = "NISO204"
DEVICE_CHECKME  = "CHECKME"
DEVICE_BERRYMED = "BERRYMED"
DEVICE_LS06     = "LS06"

# Hb recalibration — the Hb model systematically OVER-READS by a roughly constant offset
# (cohort mean estimate ~12.8 vs lab ~9.1 g/dL). Subtracting it recenters the output and cut
# mean error 3.93 -> 2.40 g/dL (~39%) in analysis. This is a cohort-derived LEVEL correction,
# not a per-patient measurement (pleth morphology carries little true Hb signal), so Hb stays
# a screening indicator. Retune if the patient population changes; set 0.0 to disable.
# Glucose is intentionally left uncorrected — no recalibration improved it.
HB_BIAS_G_DL = 3.5
HB_OUTPUT_LIMITS = (3.0, 20.0)

_DEVICE_NAME_MAP = {
    "BERRYMED": "NISO101",
    "CHECKME":  "NISO103",
    "NISO204":  "NISO204",
}

# ─── Redis ────────────────────────────────────────────────────────────────────

def _validate_redis_configuration():
    cloud_redis = isinstance(cfg.REDIS_HOST, str) and (
        cfg.REDIS_HOST.endswith(".cache.amazonaws.com") or
        cfg.REDIS_HOST.endswith(".redis.cache.windows.net") or
        cfg.REDIS_HOST.endswith(".redis.cache.azure.com")
    )
    if not getattr(cfg, "REDIS_URL", None):
        if cfg.REDIS_HOST in {"localhost", "127.0.0.1"}:
            print("[REDIS] WARNING: REDIS_HOST is set to localhost. In container deployment, set REDIS_HOST=redis or REDIS_URL=redis://redis:6379.")
            print("[REDIS] If Redis is external, configure REDIS_HOST/REDIS_PORT or REDIS_URL correctly.")
            sys.stdout.flush()
        elif cloud_redis and not getattr(cfg, "REDIS_TLS", False):
            print("[REDIS] WARNING: Cloud Redis host detected but REDIS_TLS=false. If this is AWS ElastiCache or another managed service, use REDIS_TLS=true or REDIS_URL=rediss://<host>:6379.")
            sys.stdout.flush()


_validate_redis_configuration()
print(f"[REDIS] Connecting to {cfg.REDIS_HOST}:{cfg.REDIS_PORT}... {'(TLS)' if getattr(cfg, 'REDIS_TLS', False) else ''}")
if getattr(cfg, "REDIS_URL", None):
    print(f"[REDIS] Using REDIS_URL={cfg.REDIS_URL}")
if getattr(cfg, "REDIS_TLS", False) and not getattr(cfg, "REDIS_URL", None):
    print("[REDIS] TLS mode enabled via REDIS_TLS=true")
sys.stdout.flush()
try:
    redis_kwargs = {
        "host": cfg.REDIS_HOST,
        "port": cfg.REDIS_PORT,
        "decode_responses": True,
        "socket_connect_timeout": 5,
        "socket_timeout": 5,
    }
    if getattr(cfg, "REDIS_PASSWORD", None):
        redis_kwargs["password"] = cfg.REDIS_PASSWORD
    if getattr(cfg, "REDIS_TLS", False):
        redis_kwargs["ssl"] = True

    _redis = redis_lib.Redis(**redis_kwargs)
    _redis.ping()
    print("[REDIS] Connected OK.")
    sys.stdout.flush()
except Exception as e:
    print("[REDIS] FATAL: Cannot connect to Redis. Verify REDIS_HOST/REDIS_PORT or REDIS_URL and ensure Redis is reachable from this container.")
    print(f"[REDIS] Current config: REDIS_HOST={cfg.REDIS_HOST}, REDIS_PORT={cfg.REDIS_PORT}, REDIS_URL={getattr(cfg, 'REDIS_URL', None)}, REDIS_TLS={getattr(cfg, 'REDIS_TLS', False)}")
    if isinstance(cfg.REDIS_HOST, str) and cfg.REDIS_HOST.endswith(".cache.amazonaws.com") and not getattr(cfg, "REDIS_TLS", False):
        print("[REDIS] NOTE: AWS ElastiCache endpoints typically require TLS. Set REDIS_TLS=true or REDIS_URL=rediss://<host>:6379.")
    print(f"[REDIS] Error: {type(e).__name__}: {e}")
    if hasattr(e, "__cause__") and e.__cause__:
        print(f"[REDIS] Cause: {type(e.__cause__).__name__}: {e.__cause__}")
    sys.stdout.flush()
    sys.exit(1)

def _ref_write(adm_id, sbp, dbp, timestamp, check=None, trusted=None, ch=None):
    """check: why this cuff looks wrong (None = it passed the cuff check). trusted: the newest cuff
    that passed, dict(sbp, dbp, ts) - the cuff check measures a jump against it. ch: the cuff-history
    prediction made when this cuff arrived (None = none / model off)."""
    _redis.setex(
        f"ref:{adm_id}",
        cfg.REDIS_REF_TTL,
        json.dumps({"sbp": sbp, "dbp": dbp, "timestamp": timestamp, "check": check, "trusted": trusted,
                    "ch": ch})
    )


# ── Cuff-history alert (2026-12-10): "this cuff is unusual for this patient - take another" ───────
# When a cuff arrives, the patient's earlier cuffs alone (no pleth) predict whether the NEXT cuff will
# differ by >= 15 systolic or >= 10 diastolic. Above the frozen threshold (alerts on ~20% of cuffs) every
# value until the next cuff carries alert RECHECK_CUFF with the likely direction; the next cuff confirms
# it or not. Pre-registered (test_pipeline/CUFF_HISTORY_PREREG.md): NISO206-hospital facility-held-out
# precision 64.6% vs 39.2% base (lift 1.65, beats "big jump since last cuff" by +4.9 pts [+3.8, +6.0]);
# NISO101 patients, never trained on: precision 60.4% vs 39.5% (lift 1.53 [1.26, 1.94]), direction 89%.
# What it catches: a reading out of line with the patient's own history; 96% of alerts predict a return
# toward the patient's usual level. It does NOT foresee a new trend (1 of 64 caught moves).
# CUFF_HISTORY_ALERT = on (default) | shadow (payload block only) | off.
try:
    import cuff_history as _CH
    CH_MODE = _CH.MODE if _CH.MODE in ("off", "shadow", "on") else "shadow"
    _ch_model = _CH.CuffHistoryModel() if CH_MODE != "off" else None
    if _ch_model is not None:
        print(f"[CUFF_HISTORY] model {_ch_model.version} loaded | mode={CH_MODE} | threshold={_ch_model.threshold:.3f}")
except Exception as _e:
    print(f"[CUFF_HISTORY] disabled: {type(_e).__name__}: {_e}")
    CH_MODE, _ch_model = "off", None
sys.stdout.flush()


# The history outlives the 24-h reference: with one cuff a day, gaps of just over 24 h are normal and
# must not reset the patient to "first cuff" (the model then almost never alerts).
_CH_TTL = int(os.getenv("CUFF_HISTORY_TTL", str(14 * 86400)))


def _cuff_history_add(adm_id, ts_s, sbp, dbp):
    """Append an accepted cuff to the admission's history (oldest first) -> (history, is_repeat).
    A cuff identical to the newest stored one is not added (the model was trained on value changes)."""
    raw = _redis.get(f"cuffhist:{adm_id}")
    h = json.loads(raw) if raw else []
    if h and int(h[-1][1]) == int(sbp) and int(h[-1][2]) == int(dbp):
        return h, True
    h.append([float(ts_s or 0), float(sbp), float(dbp)])
    h.sort(key=lambda r: r[0])
    h = h[-_CH.MAX_HIST:]
    _redis.setex(f"cuffhist:{adm_id}", _CH_TTL, json.dumps(h))
    return h, False


def _cuff_history_predict(adm_id, ts, sbp, dbp):
    """-> (prediction dict to store with the reference or None, is_repeat). Never raises.
    is_repeat: the reading equals the newest stored cuff (a re-broadcast, or a manual confirmation)."""
    if _ch_model is None or CH_MODE == "off":
        return None, False
    try:
        h, repeat = _cuff_history_add(adm_id, _to_seconds(ts), sbp, dbp)
        if repeat:                       # the same reading again: nothing new to predict from
            return None, True
        r = _ch_model.predict([tuple(x) for x in h])
        if r:
            r.update(mode=CH_MODE, cuff_sbp=int(sbp), cuff_dbp=int(dbp), n_history=len(h) - 1)
        return r, False
    except Exception as e:
        print(f"[CUFF_HISTORY] adm={adm_id} prediction skipped: {type(e).__name__}: {e}")
        return None, False


def _cuff_history_msg(ch):
    way = {"up": "rise", "down": "fall"}[ch["direction"]]
    return (f"The cuff {ch['cuff_sbp']}/{ch['cuff_dbp']} is out of line with this patient's earlier cuffs: BP likely "
            f"to {way} by >= 15/10 (about {ch['pred_sbp']}/{ch['pred_dbp']}, chance {int(round(100 * ch['p_move']))}%). "
            f"Take a manual cuff to confirm.")


# ── Cuff check (2026-12-10): "is this reference believable?" ─────────────────────────────────────
# v7 only measures CHANGE from the cuff, so a wrong cuff is carried silently: the pleth cannot tell
# a 120 cuff from a 150 one. These rules only catch readings that are impossible or very unusual.
#   REJECT  (reference unchanged, CUFF_IMPLAUSIBLE): systolic <= diastolic, pulse pressure < 10,
#           systolic outside 60-260 or diastolic outside 30-150.
#   SUSPECT (taken as the reference, alert CHECK_CUFF until a confirming cuff): a jump of >= 40
#           systolic or >= 25 diastolic from the last TRUSTED cuff within 6 h; or an unusual value
#           (systolic outside 80-190, diastolic outside 40-115, pulse pressure outside 20-100) that
#           the previous cuff does not confirm (within 15/10).
#   A cuff within 15/10 of a suspect cuff confirms it and clears the check.
# On 738 NISO101-patient cuffs (CIMS sheet, dashboard exports, Mongo; 74 admissions): 1 rejected
# (82/80), 29 suspect (3.9%) - incl. the 174/99 the ward confirmed wrong, and flip-flops such as
# 165 -> 112 -> 165 within 4 minutes. EBP_CUFF_CHECK=0 turns it off.
CUFF_CHECK = os.getenv("EBP_CUFF_CHECK", "1").strip().lower() not in ("0", "false", "no", "off", "")
_CUFF_JUMP_S, _CUFF_JUMP_D, _CUFF_JUMP_H = 40, 25, 6.0


def _trusted_of(prev_ref):
    """The last trusted cuff. References stored before the cuff check have no 'trusted' field: the
    stored cuff itself is then taken as trusted."""
    if "trusted" in prev_ref:
        return prev_ref.get("trusted")
    if (prev_ref.get("sbp") or 0) > 0:
        return {"sbp": prev_ref.get("sbp"), "dbp": prev_ref.get("dbp"), "ts": prev_ref.get("timestamp")}
    return None


def _cuff_check(sbp, dbp, ts, prev_ref):
    """-> ("reject" | "suspect" | None, reason). ts and prev_ref timestamps in seconds or ms."""
    pp = sbp - dbp
    if sbp <= dbp or pp < 10 or not (60 <= sbp <= 260) or not (30 <= dbp <= 150):
        return "reject", f"{sbp}/{dbp} is not a possible blood pressure (systolic must exceed diastolic by >= 10)"
    prev_s, prev_d = prev_ref.get("sbp", 0) or 0, prev_ref.get("dbp", 0) or 0
    confirms_prev = prev_s > 0 and abs(sbp - prev_s) < 15 and abs(dbp - prev_d) < 10
    trusted = _trusted_of(prev_ref)
    if trusted and trusted.get("sbp"):
        t_now, t_old = _to_seconds(ts), _to_seconds(trusted.get("ts"))
        hours = (t_now - t_old) / 3600.0 if (t_now and t_old) else 0.0
        js, jd = sbp - trusted["sbp"], dbp - trusted["dbp"]
        if 0 <= hours <= _CUFF_JUMP_H and (abs(js) >= _CUFF_JUMP_S or abs(jd) >= _CUFF_JUMP_D) and not confirms_prev:
            return "suspect", (f"{sbp}/{dbp} is {js:+d}/{jd:+d} from the cuff {trusted['sbp']}/{trusted['dbp']} "
                               f"{hours:.1f} h earlier")
    unusual = not (80 <= sbp <= 190) or not (40 <= dbp <= 115) or not (20 <= pp <= 100)
    if unusual and not confirms_prev:
        return "suspect", f"{sbp}/{dbp} is an unusual reading (pulse pressure {pp})"
    return None, None

def _ref_read(adm_id):
    raw = _redis.get(f"ref:{adm_id}")
    return json.loads(raw) if raw else {"sbp": 0, "dbp": 0}

def _recal_write(adm_id, value):
    _redis.setex(f"recal:{adm_id}", cfg.REDIS_REF_TTL, "1" if value else "0")

def _recal_read(adm_id):
    raw = _redis.get(f"recal:{adm_id}")
    return raw == "1" if raw else False

def _primary_write(adm_id, device_type):
    _redis.setex(f"primary:{adm_id}", cfg.REDIS_REF_TTL, device_type)

def _primary_read(adm_id):
    raw = _redis.get(f"primary:{adm_id}")
    return raw if raw else None

# ─── v7 BP engine ─────────────────────────────────────────────────────────────
# BP is owned by v7 (delta-from-cuff model, 15-minute wall-clock slots, latched alert).
# Its per-admission state lives in Redis next to the cuff reference, so it survives
# restarts and is shared across pods. The legacy engine above is kept ONLY for Hb and
# glucose. See v7_engine.py and docs/V7_PIPELINE.md.
try:
    from v7_engine import V7Engine, WINDOW_SEC as V7_WINDOW_SEC
    v7_engine = V7Engine(_redis)
except Exception as e:
    print(f"[V7]   FATAL: v7 engine failed to load — {e}")
    sys.stdout.flush()
    sys.exit(1)

# ─── Session helpers (Redis-backed, survives restarts & works across pods) ────
SESSION_TTL = 7200  # 2 hours — longer than any possible 15-min session

def _session_read(adm_id):
    """Read session from Redis. Returns None if no session exists."""
    raw = _redis.get(f"session:{adm_id}")
    return json.loads(raw) if raw else None

def _session_write(adm_id, session):
    """Write session to Redis with TTL."""
    _redis.setex(f"session:{adm_id}", SESSION_TTL, json.dumps(session))

def _session_delete(adm_id):
    """Remove session from Redis (e.g. on hard reset)."""
    _redis.delete(f"session:{adm_id}")

# ─────────────────────────────────────────────────────────────────────────────
# 2. Smart Device Detection
# ─────────────────────────────────────────────────────────────────────────────
_DEVICE_INPUT_MAP = {
    "NISO101": DEVICE_BERRYMED,
    "NISO103": DEVICE_CHECKME,
    "NISO204": DEVICE_NISO204,
}

_DEVICE_HZ_MAP = {
    DEVICE_NISO204:  200,
    DEVICE_CHECKME:  125,
    DEVICE_BERRYMED: 200,
}

def _resolve_facility(obj, _depth=0):
    """Find a facility id in ANY form, for the temporary facility gate — top-level or
    nested, any case/separator variant (facilityId / facility_id / FACILITY-ID / …),
    a plain `facility` string, or a nested `facility` object carrying an id. Returns
    the first facility-like value found, else None."""
    if not isinstance(obj, dict) or _depth > 5:
        return None
    for k, v in obj.items():
        kn = str(k).lower().replace("_", "").replace("-", "").replace(" ", "")
        if kn in ("facilityid", "facility", "facilitycode"):
            if isinstance(v, str) and v.strip():
                return v.strip()
            if isinstance(v, dict):                      # e.g. {"facility": {"id": "CF..."}}
                for ik, iv in v.items():
                    ikn = str(ik).lower().replace("_", "").replace("-", "").replace(" ", "")
                    if ikn in ("id", "facilityid", "code", "value") and isinstance(iv, str) and iv.strip():
                        return iv.strip()
    for v in obj.values():                               # recurse into nested blocks
        if isinstance(v, dict):
            r = _resolve_facility(v, _depth + 1)
            if r:
                return r
    return None


def _detect_device(json_data):
    """
    Resolve the device type from either nested or top-level fields.

    The payload format is not fully consistent across vendors, so we accept all of:
      - device.deviceName
      - device.deviceType
      - deviceName
      - deviceType
      - device (when it is a plain string)
    """
    def _clean(value):
        return value.strip() if isinstance(value, str) else None

    candidates = []

    # Nested device block first (common for NISO101 / NISO103 payloads)
    device_block = json_data.get("device")
    if isinstance(device_block, dict):
        candidates.extend([
            device_block.get("deviceName"),
            device_block.get("deviceType"),
        ])
    elif isinstance(device_block, str):
        candidates.append(device_block)

    # Top-level fallbacks
    candidates.extend([
        json_data.get("deviceName"),
        json_data.get("deviceType"),
        json_data.get("device"),
    ])

    # Explicitly accept the common vendor aliases used by the pipeline.
    for raw in candidates:
        value = _clean(raw)
        if not value:
            continue
        if value == "NISO206":
            return DEVICE_LS06
        if value in _DEVICE_INPUT_MAP:
            return _DEVICE_INPUT_MAP[value]
        if value in {DEVICE_BERRYMED, DEVICE_CHECKME, DEVICE_NISO204}:
            return value

    # No recognised device marker — fall back to bp field presence (LS06 cuff)
    if "bp" in json_data:
        return DEVICE_LS06
    return "UNKNOWN"

# ─────────────────────────────────────────────────────────────────────────────
# 3. The DSP Janitor (Routing & Strict 120Hz Resampling)
# ─────────────────────────────────────────────────────────────────────────────
def _preprocess_signal(raw_pleth, source_hz, target_hz, device_type):
    """Routes to specific hardware math, returns (clean_signal, sqi_info)."""
    if not raw_pleth:
        return [], {}

    sqi_info = {"score": 1.0, "valid": True, "flag": "GOOD"} # Default

    # 1. BERRYMED (NISO 101)
    if device_type == DEVICE_BERRYMED:
        from scipy.signal import medfilt as _medfilt
        raw_arr  = np.array(raw_pleth, dtype=float)
        despiked = _medfilt(raw_arr, kernel_size=5)
        p2, p98  = np.percentile(despiked, [2, 98])
        if p98 - p2 > 1e-6:
            clean_signal = np.clip((despiked - p2) / (p98 - p2), 0, 1)
        else:
            clean_signal = despiked
        
    # 2. CHECKME (NISO 103)
    elif device_type == DEVICE_CHECKME:
        # CheckmeProcessor returns (normalised, t_axis, denoised, filtered, quality_info).
        # Use the auto-sensed source_hz (not the fixed 125) so the filter matches.
        results = PROCESSORS["CHECKME"].process_data(raw_pleth, override_fs=source_hz)
        clean_signal = results[0]
        sqi_info = results[4]
        
    # 3. STANDARD (NISO 204)
    elif device_type == DEVICE_NISO204:
        clean_signal, sqi_info = PROCESSORS["NISO204"].process(raw_pleth)
        
    else:
        clean_signal = np.array(raw_pleth, dtype=float)

    # FINAL STEP FOR ALL DEVICES: Resample to exact target_hz (120 Hz)
    if source_hz != target_hz and len(clean_signal) > 0:
        target_length = int(len(clean_signal) * (target_hz / source_hz))
        resampled = signal.resample(np.array(clean_signal, dtype=float), target_length)
        return list(resampled), sqi_info
        
    return list(clean_signal), sqi_info

# ─────────────────────────────────────────────────────────────────────────────
# 4. Helpers for the v7 path
# ─────────────────────────────────────────────────────────────────────────────

def _to_seconds(t):
    """Device / Nexus timestamps arrive in seconds or milliseconds. Normalise to seconds."""
    if not isinstance(t, (int, float)) or t <= 0:
        return None
    return float(t) / 1000.0 if t > 1e11 else float(t)


# How far the device epochTime may sit from the wall clock before it is distrusted. A day in
# production; set it very large (e.g. 10 years) to REPLAY historical captures through the
# pipeline with their original timestamps, so slots and gaps follow device time.
EPOCH_TS_MAX_SKEW_SEC = float(os.getenv("EBP_EPOCH_TS_MAX_SKEW_SEC", "86400"))


def _epoch_ts(json_data):
    """Time of this pleth epoch, used for the 15-minute slot key. The device epochTime when
    it is plausible (within EPOCH_TS_MAX_SKEW_SEC of now), else the wall clock."""
    t = _to_seconds(json_data.get("epochTime"))
    now = time.time()
    if t is None or abs(t - now) > EPOCH_TS_MAX_SKEW_SEC:
        return now
    return t


def _category(sbp, dbp):
    """Same thresholds the pipeline has always used for the reference category."""
    if sbp < 90 or dbp < 60:
        return "hypo"
    if sbp > 140 or dbp > 90:
        return "hyper"
    return "normal"


def _legacy_hb_glu(model_ready_pleth, age, gender, bmi, adm_id, device_type):
    """Hb and glucose from the legacy engine. Its BP output is discarded — v7 owns BP.
    Returns (hb, glucose), either may be None."""
    try:
        r = ai_engine.analyze(pleth_array=model_ready_pleth, fs=120, age=age, gender=gender,
                              bmi=bmi, adm_id=adm_id, device_type=device_type)
    except Exception as e:
        print(f"[HBGLU] adm={adm_id} | legacy engine failed: {e}")
        sys.stdout.flush()
        return None, None
    hb, glu = r.get("hb"), r.get("glucose")
    # Recenter Hb by the known systematic over-read (see HB_BIAS_G_DL).
    hb = round(float(np.clip(float(hb) - HB_BIAS_G_DL, *HB_OUTPUT_LIMITS)), 1) if isinstance(hb, (int, float)) else None
    glu = int(round(float(glu))) if isinstance(glu, (int, float)) else None
    return hb, glu
# ─────────────────────────────────────────────────────────────────────────────
# 5. Main Processing Entry Point
# ─────────────────────────────────────────────────────────────────────────────
def _niso101_pr_from_pr_all(json_data):
    """NISO101 (BerryMed) ONLY: the incoming `spo2` block carries a per-sample pulse-rate
    array under `PR_ALL`. Set `spo2.PR` = mean of the physiologically-plausible
    (25-220 bpm) samples. `PR_ALL` and everything else in `spo2` (including the SpO2
    samples) are left EXACTLY as received; no other device is affected."""
    sp = json_data.get("spo2")
    if not isinstance(sp, dict):
        return
    arr = sp.get("PR_ALL")
    if isinstance(arr, list):
        vals = [float(x) for x in arr if isinstance(x, (int, float)) and 25 <= float(x) <= 220]
        if vals:
            sp["PR"] = int(round(sum(vals) / len(vals)))


# Only these statuses carry a BP estimate meant to be SHOWN, as lowercase bp.estimated_*. Every
# other status still reaches the backend (for storage / audit) with display=false; when it has a
# per-epoch value (accumulating) that value goes under capital-E bp.Estimated_*, so a reader of
# bp.estimated_sbp (exact, case-sensitive) never shows it.
DISPLAY_STATUSES = {"success", "alert"}

# The estimate keys in the bp block. Always integers.
_EST_KEYS = ("estimated_sbp", "estimated_dbp", "estimated_map")
_HIDDEN_EST_KEYS = ("Estimated_sbp", "Estimated_dbp", "Estimated_map")

# Top-level keys this service owns. Every other key in the output is the input packet's own field,
# passed through exactly as received; ours are only added when the input does not have them.
_OUTPUT_KEYS = {"status", "display", "error_code", "message", "confidence", "reading_count",
                "alert", "sqi", "trending", "morphology_change", "window", "hemoglobin", "cuff_check",
                "cuff_history", "estimated_glucose", "elapsed_seconds", "target_seconds"}

# A displayed estimate outside this range is not published as an estimate (the backend treats any
# value > 0 as valid and runs its alert rules on it). The cuff gate only rejects <=0 and >=400/200,
# so a bad manual cuff could otherwise carry v7 (cuff +-25) to a value <= 0.
_EST_SBP_RANGE = (float(os.getenv("EBP_EST_SBP_MIN", "40")), float(os.getenv("EBP_EST_SBP_MAX", "300")))
_EST_DBP_RANGE = (float(os.getenv("EBP_EST_DBP_MIN", "20")), float(os.getenv("EBP_EST_DBP_MAX", "200")))


# Device SpO2 / PR error flags inside the spo2 block (Mongo spelling, then live-socket spelling).
_SPO2_ERR_KEYS, _SPO2_MSG_KEYS = ("spo2Error", "SPO2_ERROR"), ("spo2ErrorMsg", "SPO2_ERROR_MSG", "sp2ErrorMsg")
_PR_ERR_KEYS, _PR_MSG_KEYS = ("prError", "PR_ERROR"), ("prErrorMsg", "PR_ERROR_MSG")
_OK_MSGS = {"", "NONE", "NO ERROR", "NO_ERROR", "OK"}
# Statuses whose packet must not carry a SpO2, PR or estimated BP value.
_NULL_STATUSES = {"poor_signal", "error"}


def _device_flagged(block, err_keys, msg_keys):
    """True when the device marks this reading invalid: a non-zero error number, or an error
    message that is not a *_VALID / no-error message (e.g. SPO2_UNKNOWN_ERROR, PR_INVALID_DATA)."""
    for k in err_keys:
        v = block.get(k)
        if isinstance(v, (int, float)) and not isinstance(v, bool) and v != 0:
            return True
    for k in msg_keys:
        v = block.get(k)
        if isinstance(v, str):
            m = v.strip().upper()
            if m not in _OK_MSGS and not m.endswith("_VALID"):
                return True
    return False


def _null_on_error(out):
    """On poor signal, flat signal, any error, or a device SpO2 / PR error, send SpO2, PR and the
    estimated BP as null instead of leaving them out or sending a value. Cuff readings are never
    touched. A packet nulled this way is never displayed."""
    sp = out.get("spo2") if isinstance(out.get("spo2"), dict) else None
    bad_spo2 = sp is not None and _device_flagged(sp, _SPO2_ERR_KEYS, _SPO2_MSG_KEYS)
    bad_pr = sp is not None and _device_flagged(sp, _PR_ERR_KEYS, _PR_MSG_KEYS)
    if not (bad_spo2 or bad_pr or out.get("status") in _NULL_STATUSES):
        return out
    if sp is not None:
        sp = dict(sp)
        upper = any(k in sp for k in ("SPO2", "PR", "PR_ALL", "SPO2_ERROR"))
        for k in ("spo2", "SPO2", "pulseRate", "PR"):
            if k in sp:
                sp[k] = None
        sp.setdefault("SPO2" if upper else "spo2", None)
        sp.setdefault("PR" if upper else "pulseRate", None)
        out["spo2"] = sp
    bp = dict(out["bp"]) if isinstance(out.get("bp"), dict) else {}
    for k in _HIDDEN_EST_KEYS:
        if k in bp:
            bp[k] = None
    bp.update(dict.fromkeys(_EST_KEYS))
    out["bp"] = bp
    out["display"] = False
    if out.get("error_code") is None:
        out["error_code"] = ("SPO2_PR_INVALID" if bad_spo2 and bad_pr
                             else "SPO2_INVALID" if bad_spo2 else "PR_INVALID")
        out["message"] = (f"{out.get('message', '')} Device reported "
                          f"{'SpO2 and PR' if bad_spo2 and bad_pr else 'SpO2' if bad_spo2 else 'PR'} "
                          f"invalid; SpO2, PR and estimated BP sent as null.").strip()
    return out


def _estimate_valid(sbp, dbp):
    if not isinstance(sbp, (int, float)) or not isinstance(dbp, (int, float)):
        return False
    return (_EST_SBP_RANGE[0] <= sbp <= _EST_SBP_RANGE[1]
            and _EST_DBP_RANGE[0] <= dbp <= _EST_DBP_RANGE[1] and sbp > dbp)


def process_vitals(json_data):
    """Takes JSON, identifies device, routes to DSP, and returns AI predictions.

    The output is the INPUT packet with our fields added: every input field keeps its name and
    value, and in the bp block only estimated_sbp / estimated_dbp / estimated_map are ours to set.
    Every result carries display (true only for success/alert) and error_code (null unless
    something went wrong or the packet was ignored). Estimates are integers with a MAP, and only
    sent when inside the physiological range: lowercase estimated_* on success/alert, capital-E
    Estimated_* on every other status that has a value (accumulating). On poor/flat signal, any
    error, or a device SpO2 / PR error, SpO2, PR and the estimated BP are sent as null."""
    result = _process_vitals(json_data)
    if not isinstance(result, dict):
        return result                     # None = facility-gated, nothing to emit
    bp = dict(result.pop("bp", None) or {})
    s, d = bp.pop("estimated_sbp", None), bp.pop("estimated_dbp", None)
    bp.pop("estimated_map", None)
    valid = _estimate_valid(s, d)
    if result.get("status") in DISPLAY_STATUSES and not valid:
        result.update(status="error", error_code="ESTIMATE_OUT_OF_RANGE",
                      message=f"Estimate {s}/{d} outside the valid range; not published.")
    elif valid:
        s, d = int(round(s)), int(round(d))
        keys = _EST_KEYS if result.get("status") in DISPLAY_STATUSES else _HIDDEN_EST_KEYS
        bp.update(zip(keys, (s, d, int(round((s + 2 * d) / 3)))))
    result["display"] = result.get("status") in DISPLAY_STATUSES
    result.setdefault("error_code", None)

    out = dict(json_data)
    for k, v in result.items():
        if k in _OUTPUT_KEYS or k not in out:
            out[k] = v
    in_bp = json_data.get("bp")
    if bp:
        if isinstance(in_bp, dict):       # input bp fields win; only the estimates are ours
            bp = {**bp, **in_bp, **{k: bp[k] for k in _EST_KEYS + _HIDDEN_EST_KEYS if k in bp}}
        out["bp"] = bp
    return _null_on_error(out)


def _process_vitals(json_data):
    adm_id = json_data.get("admissionId") or json_data.get("PatId") or json_data.get("deviceID") or json_data.get("BLEDeviceID", "UNKNOWN_PATIENT")

    # ── TEMPORARY FACILITY GATE ───────────────────────────────────────────────
    # Work ONLY for the allowed facilities (CF1315821527, CF199221737, CF965742886, CF1094500946). Any other facility →
    # return None: do nothing and emit no packet at all. Configurable via
    # EBP_ALLOWED_FACILITY (set empty to disable). REMOVE after the trial.
    _allowed_facility = os.getenv("EBP_ALLOWED_FACILITY", "CF1315821527,CF199221737,CF965742886,CF1094500946")
    if _allowed_facility:
        _allowed_set = {f.strip() for f in _allowed_facility.split(",") if f.strip()}
        _fac = _resolve_facility(json_data)
        if _fac not in _allowed_set:
            return None

    device_type = _detect_device(json_data)

    # NISO204 is not processed at all (2026-11-10): no BP estimation, no SpO2 / PR handling, no
    # device lock, nothing published - exactly like a facility outside the gate. Its pleth is ~60 Hz
    # (not the 200 Hz the DSP assumed), so every packet ended as poor_signal and its valid SpO2 / PR
    # were sent as null. NISO204 cuffs were never used as references (only NISO206 / manual are).
    if device_type == DEVICE_NISO204:
        print(f"[SKIP] adm={adm_id} | device=NISO204 not processed - no output")
        sys.stdout.flush()
        return None

    # NISO101 (BerryMed) ONLY: the spo2 block carries a per-sample pulse-rate array
    # under `PR_ALL`. Add `spo2.PR` = mean of the plausible (25-220 bpm) samples;
    # `PR_ALL` and the spo2/SpO2 samples are left untouched. NISO103 and every other
    # device are left exactly as they were before the PR changes.
    if device_type == DEVICE_BERRYMED:
        _niso101_pr_from_pr_all(json_data)

    # --- PATHWAY 1: THE BP CUFF (Update Reference Storage) ---
    if device_type == DEVICE_LS06:
        bp_block = json_data.get("bp", {}) or json_data
        # streaming packets carry the bp block with every field null -> treat null as 0
        # ("no reading"), which the empty-reading check below then ignores
        _n0 = lambda v: int(v) if isinstance(v, (int, float)) or (isinstance(v, str) and v.strip().lstrip("-").isdigit()) else 0
        sys_val    = _n0(bp_block.get("BPSYS",  bp_block.get("bpSystolic",  bp_block.get("BPSystolic",  0))))
        dia_val    = _n0(bp_block.get("BPDIA",  bp_block.get("bpDiastolic", bp_block.get("BPDiastolic", 0))))
        # live NISO206 sends the device error as bp.bpError (bpErrorMsg says what, e.g. BP_CUFF_LOOSE)
        cuff_error = next((_n0(bp_block.get(k)) for k in ("BP_ERROR", "bpError", "BPError")
                           if _n0(bp_block.get(k)) != 0), 0)

        # A cuff packet is used ONLY when it carries a BP reading (2026-12-16): no reading (the
        # streaming packets' all-null bp block, 0/0 or a missing half), a device error (BP_ERROR /
        # bpError non-zero) or the 511/255 error sentinel -> nothing is processed and NO payload is
        # sent, exactly like NISO204. The reference is unchanged. (These used to go out as
        # CUFF_EMPTY / CUFF_HW_ERROR / CUFF_SENTINEL packets: ~11,900 NISO206 packets in 3 days.)
        # 0/0 must never become a reference: some monitors (e.g. LEPU) interleave it with the real
        # value, and taking it would make every following real value look like a NEW cuff.
        if cuff_error != 0 or sys_val <= 0 or dia_val <= 0 or sys_val >= 400 or dia_val >= 200:
            _why = (f"device error {cuff_error} {bp_block.get('bpErrorMsg') or bp_block.get('BP_ERROR_MSG') or ''}".strip()
                    if cuff_error != 0 else "error sentinel" if (sys_val >= 400 or dia_val >= 200) else "no reading")
            print(f"[SKIP] adm={adm_id} | cuff packet without a BP reading ({sys_val}/{dia_val}, {_why}) - no output")
            sys.stdout.flush()
            return None

        # --- CASE 2: REFERENCE HANDLING ---
        now = time.time()
        session = _session_read(adm_id)

        # Read OLD reference before overwriting — needed to detect if value changed.
        prev_ref = _ref_read(adm_id)
        # Did the cuff value actually change vs the stored reference?
        ref_changed = (abs(prev_ref.get("sbp", 0) - sys_val) >= 5 or
                       abs(prev_ref.get("dbp", 0) - dia_val) >= 5)
        # A MANUAL reference (staff-entered) is deliberate; so is any genuinely NEW cuff
        # value. Accept those IMMEDIATELY — do not sit in the 15-min stability cooldown.
        _is_manual = bool(json_data.get("isManual")) or (json_data.get("deviceName") == "MANUAL")

        # The cooldown now ONLY suppresses repeated / IDENTICAL re-sends of the same value
        # (Nexus re-broadcasts the same manual reference); this is what prevents the
        # infinite loop of immediate checks and repeated ALERT outputs. A changed or
        # manual reference is always taken.
        #
        # v7: nothing sets last_confirmation_time any more, so that cooldown never fired and
        # every re-send was re-written with a NEW timestamp — and v7 keys a cuff by its
        # timestamp, so each re-send rebuilt the anchor and no value was ever published for
        # monitors that re-broadcast their last NIBP (e.g. LEPU). An unchanged, non-manual
        # value now keeps the stored reference and its original timestamp.
        if not ref_changed and not _is_manual and prev_ref.get("sbp", 0) > 0:
            # ...but a reading 1-4 mmHg off is a new measurement for the cuff history (an exact
            # re-broadcast is not): it answers the previous prediction and makes a new one
            _ch, _rep = _cuff_history_predict(adm_id, json_data.get("epochTime", 0), sys_val, dia_val)
            if not _rep and CH_MODE != "off":
                prev_ref["ch"] = _ch
                _redis.setex(f"ref:{adm_id}", cfg.REDIS_REF_TTL, json.dumps(prev_ref))
                if _ch:
                    print(f"[CUFF_HISTORY] adm={adm_id} | near-repeat cuff {sys_val}/{dia_val} | p_move={_ch['p_move']} "
                          f"alert={_ch['alert']} | {_ch['direction']} | mode={CH_MODE}")
                    sys.stdout.flush()
            return {
                "status": "ignored",
                "error_code": "CUFF_DUPLICATE",
                "admissionId": adm_id,
                "message": f"Duplicate reference ignored (value unchanged at {sys_val}/{dia_val}; "
                           f"reference kept from {prev_ref.get('timestamp')})."
            }

        # Is this cuff believable? (see _cuff_check)
        _cuff_ts = json_data.get("epochTime", 0)
        _verdict, _why = _cuff_check(sys_val, dia_val, _cuff_ts, prev_ref) if CUFF_CHECK else (None, None)
        if _verdict == "reject":
            print(f"[REF]  Cuff REJECTED | admissionId={adm_id} | {_why}")
            sys.stdout.flush()
            return {
                "status": "error",
                "error_code": "CUFF_IMPLAUSIBLE",
                "alert": "CHECK_CUFF",
                "admissionId": adm_id,
                "message": f"Cuff reading rejected: {_why}. Reference unchanged - please re-take a manual cuff."
            }
        if _verdict == "suspect":
            _trusted = _trusted_of(prev_ref)
        else:
            _trusted = {"sbp": sys_val, "dbp": dia_val, "ts": _cuff_ts}

        # cuff-history prediction for the NEXT cuff (see _cuff_history_predict)
        _ch, _ = _cuff_history_predict(adm_id, _cuff_ts, sys_val, dia_val)   # a repeat (manual confirm) -> None
        if _ch:
            print(f"[CUFF_HISTORY] adm={adm_id} | cuff {sys_val}/{dia_val} | p_move={_ch['p_move']} alert={_ch['alert']} "
                  f"| {_ch['direction']} -> {_ch['pred_sbp']}/{_ch['pred_dbp']} | history {_ch['n_history']} | mode={CH_MODE}")
            sys.stdout.flush()

        # Store this as the ground truth for this patient
        _ref_write(adm_id, sys_val, dia_val, _cuff_ts, check=_why if _verdict == "suspect" else None,
                   trusted=_trusted, ch=_ch)
        print(f"[REF]  Reference BP received | admissionId={adm_id} | SBP={sys_val} DBP={dia_val} | manual={_is_manual} changed={ref_changed}")
        sys.stdout.flush()

        if session is None:
            _needs_recal = _recal_read(adm_id)
            session = {
                "start_time": time.time(),
                "readings": [],
                "is_first_reading": {},
                "needs_recalibration": _needs_recal,
                "current_interval": 1200 if _needs_recal else 900,
                "last_confirmation_time": 0,
                "deltas": [],
                "baseline_delta": None,
                "aix_values": [],
                "aix_history": [],
            }
        elif ref_changed:
            # New cuff reading from staff → trigger immediate re-check
            print(f"[REF]  Reference changed {prev_ref.get('sbp')}/{prev_ref.get('dbp')} -> {sys_val}/{dia_val} | triggering re-check")
            sys.stdout.flush()
            session["is_first_reading"] = {}
        # else: same reference repeated — keep session state, no re-check needed

        _session_write(adm_id, session)

        if _verdict == "suspect":
            print(f"[REF]  Cuff SUSPECT | admissionId={adm_id} | {_why}")
            sys.stdout.flush()
            return {
                "status": "ignored",
                "error_code": "CUFF_CHECK",
                "alert": "CHECK_CUFF",
                "admissionId": adm_id,
                "message": (f"Reference BP for {adm_id} updated to {sys_val}/{dia_val}, but {_why} - please re-take "
                            f"a manual cuff to confirm. Estimates carry the CHECK_CUFF alert until then.")
            }
        if _ch and _ch["alert"] and CH_MODE == "on":
            return {
                "status": "ignored",
                "error_code": "CUFF_RECHECK",
                "alert": "RECHECK_CUFF",
                "admissionId": adm_id,
                "cuff_history": _ch,
                "message": (f"Reference BP for {adm_id} updated to {sys_val}/{dia_val}. " + _cuff_history_msg(_ch) +
                            " Estimates carry the RECHECK_CUFF alert until the next cuff.")
            }
        return {
            "status": "ignored",
            "admissionId": adm_id,
            "message": (f"Reference BP for {adm_id} updated to {sys_val}/{dia_val}. v7 re-anchors to it only if it "
                        f"differs from the current anchor by >=15 systolic or >=10 diastolic.")
        }

    # --- PATHWAY 2: CONTINUOUS MONITORS (For AI) ---
    _meta = {k: json_data[k] for k in [
        "category", "patientName", "assignedDoctor", "deviceId",
        "epochTime", "seqNum", "seqPart", "spo2", "device",
        "cgroup", "pgroup", "facilityId", "patientId",
    ] if k in json_data}

    if device_type == "UNKNOWN":
        return {**_meta, "status": "error", "error_code": "UNKNOWN_DEVICE", "admissionId": adm_id,
                "message": f"Unknown deviceName: {json_data.get('deviceName')}. Expected NISO101/NISO103."}

    # --- PRIMARY DEVICE LOCK (NISO101 preferred) ---
    # NISO101 (BERRYMED) is always the main BP-estimation device: whenever a 101 packet
    # arrives it claims/takes over the primary slot. Any other PPG device (204/103) is used
    # for estimation only when 101 does NOT own the admission, so 204 readings never mix
    # into a 101 admission's 15-minute average. Once 101 owns the admission there is no
    # handover back to another device (the lock persists even if 101 goes silent). The
    # normal 1800-sample minimum still applies to whichever device is primary.
    _primary = _primary_read(adm_id)
    if device_type == DEVICE_BERRYMED:
        if _primary != DEVICE_BERRYMED:
            _primary_write(adm_id, DEVICE_BERRYMED)
        _primary = DEVICE_BERRYMED
    elif _primary is None:
        _primary_write(adm_id, device_type)
        _primary = device_type
    elif _primary != device_type:
        print(f"[LOCK] adm={adm_id} | device={device_type} ignored | admission locked to primary={_primary}")
        sys.stdout.flush()
        return {**_meta, "status": "ignored", "error_code": "DEVICE_LOCKED", "admissionId": adm_id,
                "deviceName": _DEVICE_NAME_MAP.get(device_type, device_type),
                "deviceType": "BP_SPO2",
                "message": f"Device {_DEVICE_NAME_MAP.get(device_type, device_type)} ignored. "
                           f"Admission locked to primary device {_DEVICE_NAME_MAP.get(_primary, _primary)}."}

    actual_hz = _DEVICE_HZ_MAP.get(device_type, 120)
    pleth_obj = json_data.get("pleth", {}) or {}
    raw_pleth = (
        pleth_obj.get("plethWave")
        or pleth_obj.get("PLETH")
        or pleth_obj.get("plethwave")
        or pleth_obj.get("pleth_wave")
        or []
    )

    # FIX #1 — NISO103 signed-int8 wraparound. CHECKME sends the pleth as SIGNED int8,
    # but the true signal is UNSIGNED 0-255. Any true value > 127 wraps to a negative
    # (e.g. 130 -> -126), turning pulse PEAKS into deep troughs and making the AI read BP
    # far too low — worst at high BP, where more peaks cross 127. Re-read as unsigned
    # (x + 256 for negatives) so the waveform shape, and thus the estimate, are correct.
    # NISO103/CHECKME only; a no-op on clean epochs and untouched for other devices.
    if device_type == DEVICE_CHECKME and isinstance(raw_pleth, list):
        raw_pleth = [(x + 256 if isinstance(x, (int, float)) and x < 0 else x)
                     for x in raw_pleth]

    # CHECKME (NISO103) epochs are 30s but the real sample rate varies by firmware
    # (~100-120 Hz). Auto-sense it from the sample count instead of assuming 125 Hz,
    # so the bandpass / beat-timing math matches the actual signal.
    if device_type == DEVICE_CHECKME and raw_pleth:
        sensed_hz = round(len(raw_pleth) / 30)
        if 80 <= sensed_hz <= 200:
            actual_hz = sensed_hz

    # NISO101 comes in two hardware variants with the same 18 s epoch: BerryMed (fw V1.x,
    # 3600 samples = 200 Hz) and the LEPU-made unit (fw "RI…", 2160 samples = 120 Hz).
    # Read at 200 Hz the 120 Hz waveform is squashed (~6 beats, corr ~0.6) and v7 rejects
    # every epoch, so calibration never starts. Identify the 120 Hz unit by firmware, or by
    # its exact 2160-sample packet when the firmware arrives as "Unknown" — but never for a
    # BerryMed MAC (00:A0:50…), whose cut-short 200 Hz packets can also be 2160 long.
    if device_type == DEVICE_BERRYMED and raw_pleth:
        _dev = json_data.get("device") if isinstance(json_data.get("device"), dict) else {}
        _fw = str(_dev.get("fwVersion", "")).strip().upper()
        _mac = str(_dev.get("macAddress", "")).strip().upper()
        if _fw.startswith("RI") or (len(raw_pleth) == 2160 and not _mac.startswith("00:A0:50")):
            actual_hz = 120

    # 1. Clean and enforce 120Hz
    model_ready_pleth, sqi_info = _preprocess_signal(raw_pleth, actual_hz, 120, device_type)

    if isinstance(sqi_info, dict) and not sqi_info.get("valid", True):
        sqi_flag = sqi_info.get("flag", "INVALID")
        return {**_meta,
            "status": "poor_signal",
            "error_code": "POOR_SIGNAL",
            "admissionId": adm_id,
            "deviceName": _DEVICE_NAME_MAP.get(device_type, device_type),
            "deviceType": "BP_SPO2",
            "timestamp": int(time.time()),
            "sqi": sqi_info,
            "message": f"Poor signal quality ({sqi_flag}). Skipping inference."
        }

    if len(model_ready_pleth) > 0:
        _arr = np.array(model_ready_pleth)
        _tail = _arr[len(_arr) // 3:]
        _tail_std = float(_tail.std())
        _tail_amp = float(_tail.max() - _tail.min())
        _peaks, _ = signal.find_peaks(_arr, distance=36, height=float(_arr.mean()))
        _is_flat = (_tail_std < 0.01 or _tail_amp < 0.05) or len(_peaks) < 5
        print(f"[SQI]  adm={adm_id} | device={device_type} | samples={len(_arr)} | std={_tail_std:.4f} | amp={_tail_amp:.4f} | peaks={len(_peaks)} | flat={_is_flat}")
        sys.stdout.flush()
        if _is_flat:
            _flat_sqi = {"score": 0.0, "valid": False, "flag": "FLAT_SIGNAL"}
            return {**_meta,
                "status": "poor_signal",
                "error_code": "FLAT_SIGNAL",
                "admissionId": adm_id,
                "deviceName": _DEVICE_NAME_MAP.get(device_type, device_type),
                "deviceType": "BP_SPO2",
                "timestamp": int(time.time()),
                "sqi": _flat_sqi,
                "message": "Flat signal detected. No physiological waveform present."
            }

    if len(model_ready_pleth) < 120:
        return {**_meta, "status": "error", "error_code": "SIGNAL_TOO_SHORT", "admissionId": adm_id, "message": "Signal too short for AI inference."}

    pleth_out = [round(float(x), 6) for x in model_ready_pleth]

    # 2. Demographics — only the legacy Hb / glucose engine uses them
    age = json_data.get("Age", 35)
    gender = json_data.get("Gender", "Male")
    bmi = json_data.get("BMI", 24)

    now = time.time()
    dev_name = _DEVICE_NAME_MAP.get(device_type, device_type)
    common = {**_meta, "admissionId": adm_id, "deviceName": dev_name,
              "deviceType": "BP_SPO2", "timestamp": int(now)}

    try:
        # 3. Hb / glucose — legacy engine on the 120 Hz cleaned signal (BP output ignored)
        hb_pred, glu_pred = _legacy_hb_glu(model_ready_pleth, age, gender, bmi, adm_id, device_type)

        # 4. BP — v7 on the RAW samples at the device rate. v7 does its own polarity
        #    correction, band-pass, beat ensemble and quality gate, exactly as validated.
        patient_ref = _ref_read(adm_id)
        ref_s = patient_ref.get("sbp", 0) or 0
        ref_d = patient_ref.get("dbp", 0) or 0
        ref_ts = _to_seconds(patient_ref.get("timestamp"))
        epoch_ts = _epoch_ts(json_data)
        if ref_s > 0:
            print(f"[REF]  Using reference | admissionId={adm_id} | SBP={ref_s} DBP={ref_d}")
            sys.stdout.flush()

        v7_in = [float(v) for v in raw_pleth if isinstance(v, (int, float, np.integer, np.floating))]
        # device pulse rate for v7's sample-rate check (NISO101 spo2.PR, set from PR_ALL above)
        _sp = json_data.get("spo2") if isinstance(json_data.get("spo2"), dict) else {}
        _pr = _sp.get("PR", _sp.get("pulseRate")) if device_type == DEVICE_BERRYMED else None
        res = v7_engine.score_epoch(adm_id, v7_in, fs=actual_hz, ts=epoch_ts,
                                    ref_sbp=ref_s, ref_dbp=ref_d, ref_ts=ref_ts,
                                    extras=(hb_pred, glu_pred),
                                    pr=(_pr if isinstance(_pr, (int, float)) else None))

        sqi_out = {**(sqi_info if isinstance(sqi_info, dict) else {}),
                   "v7_quality": res["quality"],
                   "n_beats": res["n_beats"],
                   "template_corr": res["template_corr"]}
        ev = res["epoch_value"]
        ow = res.get("open_window") or {}
        anchor = res.get("anchor") or {}
        print(f"[V7]   adm={adm_id} | {res['state']} | q={res['quality']} beats={res['n_beats']} "
              f"corr={res['template_corr']} | epoch={ev[0] if ev else '-'}/{ev[1] if ev else '-'} "
              f"| anchor={anchor.get('sbp', '-')}/{anchor.get('dbp', '-')} {res['calibrating']} "
              f"| slot good={ow.get('n_good', 0)}/{ow.get('n_epochs', 0)} | hb={hb_pred} glu={glu_pred} "
              f"| alert={res['alert'] or '-'}")
        sys.stdout.flush()

        win = res["window"]
        cal = res.get("cal")
        if win is None and cal:
            # ── CALIBRATING: the cuff itself, once per slot, until the first 15-min value ──
            # v7 is cuff + morphology change; right after a cuff that change is ~0, so the
            # honest value to show is the cuff. It reaches Kafka as a normal success payload.
            c_s, c_d = int(round(cal["sbp"])), int(round(cal["dbp"]))
            cal_payload = {**common,
                "status": "success",
                "reading_count": 0,
                "confidence": "CALIBRATING",
                "bp": {
                    "estimated_sbp": c_s,
                    "estimated_dbp": c_d,
                    "category": _category(c_s, c_d),
                    "trend": res["trend"],
                    "reference_sbp": c_s,
                    "reference_dbp": c_d,
                    "BP_ERROR": 0
                },
                "alert": res["alert"],
                "sqi": sqi_out,
                "trending": False,
                "morphology_change": "stable",
                "window": {"start": int(cal["start"]), "end": int(cal["end"]),
                           "good_epochs": 0, "epochs": 0, "established": False},
                "pleth": {"PLETH": pleth_out},
                "message": (f"Calibrating: showing the cuff reading {c_s}/{c_d} until the first v7 "
                            f"15-minute value (anchor {res['calibrating'] or 'built'}).")
            }
            if hb_pred != "N/A" and hb_pred is not None:
                cal_payload["hemoglobin"] = hb_pred
            if glu_pred != "N/A" and glu_pred is not None:
                cal_payload["estimated_glucose"] = glu_pred
            print(f"[RT_LOG] Admission: {adm_id} | v7 CALIBRATING: cuff {c_s}/{c_d} | Hb: {hb_pred} | Glu: {glu_pred}")
            sys.stdout.flush()
            return cal_payload
        if win is None:
            # ── per-epoch states: LOGGED by the consumer, never published ──────────────
            if res["state"] == "no reference":
                return {**common, "status": "ignored", "error_code": "NO_REFERENCE_CUFF", "sqi": sqi_out,
                        "message": "No reference cuff yet. v7 estimates change from a cuff, so nothing to anchor to."}
            if res["state"] == "no anchor":
                return {**common, "status": "poor_signal", "error_code": "NO_ANCHOR", "sqi": sqi_out,
                        "message": "Too few clean epochs in the hour after the cuff to anchor v7. "
                                   "No estimate until the next manual cuff."}
            if res.get("rate_mismatch"):
                return {**common, "status": "poor_signal", "error_code": "RATE_MISMATCH", "sqi": sqi_out,
                        "message": f"Epoch not scored: sample rate looks wrong ({res['rate_mismatch']})."}
            if res["state"] == "calibrating":
                return {**common, "status": "accumulating", "sqi": sqi_out,
                        "elapsed_seconds": 0, "target_seconds": int(V7_WINDOW_SEC), "bp": {},
                        "message": f"Building v7 anchor ({res['calibrating']} good epochs after the cuff)."}
            if not res["good"]:
                return {**common, "status": "poor_signal", "error_code": "EPOCH_REJECTED", "sqi": sqi_out,
                        "message": f"Epoch dropped from the 15-minute slot (v7 quality={res['quality']}, "
                                   f"beats={res['n_beats']}, corr={res['template_corr']})."}
            elapsed = int(epoch_ts - (ow.get("since") or epoch_ts))
            return {**common, "status": "accumulating", "sqi": sqi_out,
                    "elapsed_seconds": elapsed, "target_seconds": int(V7_WINDOW_SEC),
                    "bp": {"estimated_sbp": ev[0], "estimated_dbp": ev[1]} if ev else {},
                    "message": f"15-minute slot accumulating ({ow.get('n_good', 0)} good epochs)."}

        # ── a 15-minute slot closed: the ONE payload per slot that reaches Kafka ─────────
        sbp, dbp = int(round(win["sbp"])), int(round(win["dbp"]))
        ref_sbp_i = int(round(anchor["sbp"])) if anchor.get("sbp") is not None else 0
        ref_dbp_i = int(round(anchor["dbp"])) if anchor.get("dbp") is not None else 0
        trend = res["trend"]
        label = trend.get("trend", "")
        morphology = "rising" if label.startswith("Rising") else ("falling" if label.startswith("Falling") else "stable")

        # change check ("BP may have changed - take a cuff", v7_change): in shadow mode it is only
        # reported in change_check; in live mode it replaces the +-15/+-10 median alert
        chg = win.get("change")
        chg_live = bool(chg) and chg.get("mode") == "live"
        chg_msg = None
        if chg and chg["suspected"]:
            way = {"up": "likely rising", "down": "likely falling"}.get(chg["direction"], "direction unclear")
            chg_msg = f"BP may have changed ({way}) - take a manual cuff."
            print(f"[CHANGE] adm={adm_id} | {chg['direction']} | score={chg['score']} | z={chg['z']} | "
                  f"reversion={chg['reversion']} | mode={chg['mode']} | new={chg['new']}")
            sys.stdout.flush()
        alert_str = ("BP_MAY_HAVE_CHANGED" if chg_msg else "") if chg_live else win["alert"]

        # the newest cuff (it may sit inside the re-anchor range and so not be the reference in use)
        # and the pleth change the alert reads, measured since that cuff
        lc = win.get("last_cuff") or {}
        lc_s = int(round(lc["sbp"])) if lc.get("sbp") is not None else ref_sbp_i
        lc_d = int(round(lc["dbp"])) if lc.get("dbp") is not None else ref_dbp_i
        chg_s_i, chg_d_i = int(round(win.get("chg_sbp", 0.0))), int(round(win.get("chg_dbp", 0.0)))
        a_dir = {1: "up", -1: "down"}.get(win.get("alert_dir"))
        # cuff check: a suspect reference puts CHECK_CUFF on every value until a cuff confirms it
        cuff_why = patient_ref.get("check") if CUFF_CHECK else None
        # cuff-history alert: made when the current cuff arrived, held until the next cuff
        ch = patient_ref.get("ch") if CH_MODE != "off" else None
        ch_on = bool(ch) and bool(ch.get("alert")) and CH_MODE == "on"

        if cuff_why:
            if alert_str:
                print(f"[ALERT] adm={adm_id} | {alert_str} superseded by CHECK_CUFF")
            alert_str = "CHECK_CUFF"
            final_status = "alert"
            final_msg = (f"Please re-take a manual cuff: the reference {ref_sbp_i}/{ref_dbp_i} looks wrong "
                         f"({cuff_why}). The estimate {sbp}/{dbp} is relative to it.")
            print(f"[ALERT] adm={adm_id} | CHECK_CUFF | {cuff_why}")
            sys.stdout.flush()
        elif ch_on:
            if alert_str:
                print(f"[ALERT] adm={adm_id} | {alert_str} superseded by RECHECK_CUFF")
            alert_str = "RECHECK_CUFF"
            final_status = "alert"
            final_msg = _cuff_history_msg(ch) + f" (estimate {sbp}/{dbp}; held until the next cuff)"
            print(f"[ALERT] adm={adm_id} | RECHECK_CUFF | p_move={ch['p_move']} {ch['direction']}")
            sys.stdout.flush()
        elif chg_live and alert_str:
            final_status = "alert"
            final_msg = chg_msg + " (latched until a new cuff)"
        elif alert_str:
            final_status = "alert"
            final_msg = (f"v7 alert {win['alert']} {a_dir or ''} {'raised' if win['alert_new'] else 'active'}: "
                         f"pleth change {chg_s_i:+d}/{chg_d_i:+d} since the last cuff {lc_s}/{lc_d} "
                         f"(reference in use {ref_sbp_i}/{ref_dbp_i}; shown {sbp}/{dbp}). Take a manual cuff "
                         f"to confirm (latched until a new cuff).")
            print(f"[ALERT] adm={adm_id} | shown={sbp}/{dbp} raw={win['sbp_raw']}/{win['dbp_raw']} | change={chg_s_i:+d}/{chg_d_i:+d} "
                  f"| last cuff={lc_s}/{lc_d} ref={ref_sbp_i}/{ref_dbp_i} | {win['alert']} {a_dir} | new={win['alert_new']}")
            sys.stdout.flush()
        else:
            final_status = "success"
            if win.get("early"):
                final_msg = (f"First v7 value (early): median of {win['n_good']} good epochs since "
                             f"calibration; the full 15-minute value follows at the end of this slot.")
            else:
                final_msg = (f"15-minute v7 median ({win['n_good']} good of {win['n_epochs']} epochs, "
                             f"{'established' if win['established'] else 'first window'}).")

        final_payload = {**common,
            "status": final_status,
            "reading_count": win["n_good"],
            "confidence": "HIGH" if win["established"] else "LOW",
            "bp": {
                "estimated_sbp": sbp,
                "estimated_dbp": dbp,
                "category": _category(sbp, dbp),
                "trend": trend,
                "reference_sbp": ref_sbp_i,
                "reference_dbp": ref_dbp_i,
                "last_cuff_sbp": lc_s,
                "last_cuff_dbp": lc_d,
                "reference_updated": bool(lc.get("anchored", True)),
                "pleth_change_sbp": chg_s_i,
                "pleth_change_dbp": chg_d_i,
                "alert_direction": a_dir if win["alert"] else None,
                # patient prior (V7_PATIENT_PRIOR): statistical pull toward the patient's mean cuff
                # already included in estimated_*; not pleth, never part of the alert
                "prior_sbp": int(round((win.get("prior") or [0, 0])[0])),
                "prior_dbp": int(round((win.get("prior") or [0, 0])[1])),
                "BP_ERROR": 0
            },
            "alert": alert_str,
            "sqi": sqi_out,
            "trending": bool(win["hot"]),
            "morphology_change": morphology,
            "window": {"start": int(win["start"]), "end": int(win["end"]),
                       "good_epochs": win["n_good"], "epochs": win["n_epochs"],
                       "established": bool(win["established"]), "early": bool(win.get("early"))},
            "pleth": {"PLETH": pleth_out},
            "message": final_msg
        }
        if cuff_why:
            final_payload["cuff_check"] = {"suspect": True, "reason": cuff_why,
                                           "reference_sbp": ref_sbp_i, "reference_dbp": ref_dbp_i}
        if ch:
            final_payload["cuff_history"] = {k: ch.get(k) for k in (
                "alert", "p_move", "threshold", "direction", "pred_sbp", "pred_dbp", "cuff_sbp", "cuff_dbp",
                "n_history", "mode")}
        if chg:
            final_payload["change_check"] = {
                "suspected": chg["suspected"], "direction": chg["direction"], "score": chg["score"],
                "signals": chg["z"], "reversion": chg["reversion"], "mode": chg["mode"],
                "message": chg_msg}
        if win["hb"] is not None:
            final_payload["hemoglobin"] = win["hb"]
        if win["glucose"] is not None:
            final_payload["estimated_glucose"] = win["glucose"]
        print(f"[RT_LOG] Admission: {adm_id} | v7 15-min: {sbp}/{dbp} | Hb: {win['hb']} | Glu: {win['glucose']} | {final_status}")
        sys.stdout.flush()
        return final_payload
    except Exception as e:
        # Skip the bad packet. v7 state was saved by the engine before anything could raise
        # here, so the open slot is preserved.
        print(f"[ERR] Packet processing failed for {adm_id}: {e} -- packet skipped, window preserved.")
        sys.stdout.flush()
        return {"status": "error", "error_code": "INFERENCE_FAILED", "admissionId": adm_id, "message": f"AI Inference Failed: {str(e)}"}

# ─────────────────────────────────────────────────────────────────────────────
# 5. CLI Test Block
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Test Vitals Standalone Pipeline")
    parser.add_argument("input_file", help="Path to JSON file")
    args = parser.parse_args()

    if os.path.exists(args.input_file):
        with open(args.input_file, 'r') as f:
            data = json.load(f)
        result = process_vitals(data)
        print(json.dumps(result, indent=4))
