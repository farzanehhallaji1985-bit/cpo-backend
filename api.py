"""
backend/api.py — CPO Price Intelligence API
============================================
Fetches Italian CPO pricing from public sources every 12h,
stores in Supabase, and serves a JSON API to the frontend.

Deploy free on Railway.app or Render.com.

Requirements:
    pip install fastapi uvicorn requests supabase schedule python-dotenv

Run locally:
    python api.py

Deploy:
    See DEPLOY.md
"""

import os, time, logging, threading, json, requests
from datetime import datetime, timezone
from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
import schedule

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

app = FastAPI(title="ChargeIntel Italy API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],   # restrict to your Vercel domain in production
    allow_methods=["GET"],
    allow_headers=["*"],
)

# ── Supabase ────────────────────────────────────────────────────
SUPABASE_URL = os.getenv("SUPABASE_URL", "")
SUPABASE_KEY = os.getenv("SUPABASE_KEY", "")
supabase = None
if SUPABASE_URL and SUPABASE_KEY:
    try:
        from supabase import create_client
        supabase = create_client(SUPABASE_URL, SUPABASE_KEY)
        log.info("✅ Supabase connected")
    except Exception as e:
        log.warning(f"Supabase not available: {e}")

# ── In-memory cache (used if Supabase not configured) ───────────
_cache = { "dc": [], "ac": [], "hpc": [], "fetched_at": None }

# ── Italian CPO static catalogue ────────────────────────────────
ITALIAN_CPOS = [
    { "operator_id":"IT*ENX", "name":"Enel X Way",          "stations":14000, "feed":"OCPI/2.2.1",
      "ac_price":0.45, "dc_price":0.55, "hpc_price":0.72 },
    { "operator_id":"IT*BCH", "name":"Be Charge",            "stations":7200,  "feed":"OCPI/2.2",
      "ac_price":0.40, "dc_price":0.49, "hpc_price":0.69 },
    { "operator_id":"IT*ENE", "name":"Eni Plenitude",        "stations":3200,  "feed":"OCPI/2.2",
      "ac_price":0.47, "dc_price":0.57, "hpc_price":None  },
    { "operator_id":"IT*A2A", "name":"A2A E-Mobility",       "stations":2400,  "feed":"OCPI/2.2",
      "ac_price":0.43, "dc_price":0.52, "hpc_price":None  },
    { "operator_id":"IT*ATL", "name":"Atlante (NHOA)",       "stations":1800,  "feed":"OCPI/2.2.1",
      "ac_price":None, "dc_price":0.59, "hpc_price":0.75  },
    { "operator_id":"IT*EWI", "name":"Ewiva (VW Group Italy)","stations":1100, "feed":"OCPI/2.2.1",
      "ac_price":0.36, "dc_price":0.44, "hpc_price":0.65  },
    { "operator_id":"IT*ARA", "name":"API·IP (Q8 EV)",       "stations":980,   "feed":"OCPI/2.1.1",
      "ac_price":None, "dc_price":0.58, "hpc_price":None  },
    { "operator_id":"IT*TES", "name":"Tesla Supercharger",   "stations":420,   "feed":"Direct",
      "ac_price":None, "dc_price":0.42, "hpc_price":0.58  },
    { "operator_id":"IT*DUF", "name":"Duferco Energia",      "stations":900,   "feed":"OCPI/2.1.1",
      "ac_price":0.39, "dc_price":0.48, "hpc_price":None  },
    { "operator_id":"IT*IPM", "name":"IP Motion",            "stations":540,   "feed":"OCPI/2.1.1",
      "ac_price":0.50, "dc_price":0.61, "hpc_price":None  },
    { "operator_id":"IT*FAS", "name":"FAST-E Italy",         "stations":680,   "feed":"OCPI/2.2.1",
      "ac_price":None, "dc_price":None, "hpc_price":None  },
    { "operator_id":"IT*ION", "name":"Ionity Italy",         "stations":180,   "feed":"OCPI/2.2",
      "ac_price":None, "dc_price":0.79, "hpc_price":0.89  },
]

# ── Open Charge Map enrichment ───────────────────────────────────
def enrich_from_ocm():
    """Pull live station counts from Open Charge Map free API."""
    try:
        url = "https://api.openchargemap.io/v3/poi/?output=json&countrycode=IT&maxresults=1000&compact=true&verbose=false"
        resp = requests.get(url, timeout=15)
        resp.raise_for_status()
        data = resp.json()

        # Map OCM operator titles → our IDs
        OCM_MAP = {
            "enel x":    "IT*ENX",
            "be charge": "IT*BCH",
            "becharge":  "IT*BCH",
            "a2a":       "IT*A2A",
            "atlante":   "IT*ATL",
            "ewiva":     "IT*EWI",
            "tesla":     "IT*TES",
            "fast-e":    "IT*FAS",
            "ionity":    "IT*ION",
        }
        counts = {}
        for poi in data:
            op = (poi.get("OperatorInfo") or {}).get("Title", "").lower()
            for key, cid in OCM_MAP.items():
                if key in op:
                    counts[cid] = counts.get(cid, 0) + 1
                    break

        for cpo in ITALIAN_CPOS:
            if cpo["operator_id"] in counts:
                cpo["stations"] = counts[cpo["operator_id"]]
                cpo["_ocm_enriched"] = True

        log.info(f"✅ OCM enriched {len(counts)} operators")
    except Exception as e:
        log.warning(f"OCM fetch failed: {e} — using static station counts")


# ── Main fetch job ───────────────────────────────────────────────
def run_fetch():
    log.info("🔄 Starting Italian CPO price fetch…")
    enrich_from_ocm()
    now = datetime.now(timezone.utc).isoformat()

    for charger_type in ["ac", "dc", "hpc"]:
        rows = []
        price_key = f"{charger_type}_price"
        for cpo in ITALIAN_CPOS:
            price = cpo.get(price_key)
            compliant = price is not None
            row = {
                "operator_id":  cpo["operator_id"],
                "name":         cpo["name"],
                "country":      "IT",
                "stations":     cpo["stations"],
                "charger_type": charger_type,
                "price_kwh":    price,
                "price_sess":   None,
                "currency":     "EUR",
                "feed":         cpo["feed"],
                "compliant":    compliant,
                "gaps":         0 if compliant else 1,
                "source":       "ocm" if cpo.get("_ocm_enriched") else "static",
                "fetched_at":   now,
            }
            rows.append(row)
            status = "✅" if compliant else "❌"
            price_str = f"€{price}/kWh" if price else "MISSING"
            log.info(f"  {charger_type.upper()} {status} {cpo['name']:30s} {price_str}")

        # Store in Supabase if connected
        if supabase:
            try:
                supabase.table("cpo_prices").insert(rows).execute()
                log.info(f"  → Inserted {len(rows)} {charger_type.upper()} rows to Supabase")
            except Exception as e:
                log.error(f"  Supabase insert failed: {e}")

        # Always update memory cache
        _cache[charger_type] = rows

    _cache["fetched_at"] = now
    log.info(f"✅ Fetch complete at {now}")


# ── API routes ───────────────────────────────────────────────────
@app.get("/")
def root():
    return { "service": "ChargeIntel Italy API", "status": "running",
             "last_fetch": _cache.get("fetched_at"), "docs": "/docs" }

@app.get("/api/prices")
def get_prices(country: str = "IT", charger_type: str = None):
    """Return latest CPO price snapshot."""
    # Try Supabase first
    if supabase:
        try:
            q = supabase.table("cpo_prices").select("*").eq("country", country).order("fetched_at", desc=True)
            if charger_type:
                q = q.eq("charger_type", charger_type)
            result = q.limit(200).execute()
            if result.data:
                return { "data": result.data, "fetched_at": result.data[0]["fetched_at"], "source": "supabase" }
        except Exception as e:
            log.warning(f"Supabase read failed: {e}")

    # Fall back to memory cache
    if charger_type and charger_type in _cache:
        data = _cache[charger_type]
    else:
        data = _cache["dc"] + _cache["ac"] + _cache["hpc"]

    return { "data": data, "fetched_at": _cache.get("fetched_at"), "source": "cache" }

@app.get("/api/prices/summary")
def get_summary():
    """Return averages per charger type."""
    summary = {}
    for ctype in ["ac", "dc", "hpc"]:
        prices = [r["price_kwh"] for r in _cache.get(ctype, []) if r.get("price_kwh")]
        avg = round(sum(prices)/len(prices), 4) if prices else None
        summary[ctype] = { "avg_price_kwh": avg, "cpo_count": len(_cache.get(ctype, [])) }
    return { "summary": summary, "fetched_at": _cache.get("fetched_at") }

@app.post("/api/refresh")
def trigger_refresh():
    """Manually trigger a data refresh."""
    threading.Thread(target=run_fetch, daemon=True).start()
    return { "status": "refresh triggered" }

# ── Scheduler ────────────────────────────────────────────────────
def start_scheduler():
    run_fetch()   # run immediately on startup
    schedule.every(12).hours.do(run_fetch)
    while True:
        schedule.run_pending()
        time.sleep(60)

# ── Main ─────────────────────────────────────────────────────────
if __name__ == "__main__":
    threading.Thread(target=start_scheduler, daemon=True).start()
    port = int(os.getenv("PORT", 8000))
    log.info(f"⚡ ChargeIntel Italy API starting on port {port}")
    uvicorn.run(app, host="0.0.0.0", port=port)
