#!/usr/bin/env python3
"""
ReGrid Serverless World & Europe Grid Snapshot Aggregator (0 EUR via GitHub Actions).
Fetches live European & global electricity grid metrics + Open-Meteo wind/solar grid
and writes two compact JSON files:
  - out/world_snapshot.json  (~60-100 KB, includes `meta` health block)
  - out/wind_solar_grid.json (~30-40 KB, for optional map wind particles & solar layer)

Optional GitHub Secrets (never stored in the Android APK):
  - ENTSOE_API_KEY  (free token from transparency.entsoe.eu -> 400 req/min!)
  - EIA_API_KEY     (free token from eia.gov/opendata)
"""

from __future__ import annotations
import json
import math
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path

OUT_DIR = Path("out")
OUT_DIR.mkdir(parents=True, exist_ok=True)

USER_AGENT = "ReGrid-Snapshot-Pipeline/1.0 (+https://github.com/regrid-app)"

# IPCC AR5/AR6 median lifecycle factors (gCO2eq/kWh)
LIFECYCLE_CO2 = {
    "solar": 45.0,
    "wind_onshore": 11.0,
    "wind_offshore": 12.0,
    "hydro": 24.0,
    "biomass": 230.0,
    "nuclear": 12.0,
    "gas": 490.0,
    "hard_coal": 820.0,
    "lignite": 1050.0,
    "oil": 650.0,
    "other": 420.0,
}

# ENTSO-E Area EIC codes for major European bidding zones
ENTSOE_ZONES = {
    "DE-LU": ("10Y1001A1001A82H", "Deutschland / Luxemburg", "DE"),
    "AT": ("10YAT-APG------L", "Österreich", "AT"),
    "CH": ("10YCH-SWISSGRIDZ", "Schweiz", "CH"),
    "FR": ("10YFR-RTE------C", "Frankreich", "FR"),
    "NL": ("10YNL----------L", "Niederlande", "NL"),
    "BE": ("10YBE----------2", "Belgien", "BE"),
    "DK1": ("10YDK-1--------W", "Dänemark West (DK1)", "DK"),
    "DK2": ("10YDK-2--------M", "Dänemark Ost (DK2)", "DK"),
    "NO1": ("10YNO-1--------2", "Norwegen Südost (Oslo)", "NO"),
    "NO2": ("10YNO-2--------T", "Norwegen Südwest", "NO"),
    "SE3": ("10Y1001A1001A46L", "Schweden Stockholm (SE3)", "SE"),
    "SE4": ("10Y1001A1001A47J", "Schweden Süd (SE4)", "SE"),
    "FI": ("10YFI-1--------U", "Finnland", "FI"),
    "PL": ("10YPL-AREA-----S", "Polen", "PL"),
    "CZ": ("10YCZ-CEPS-----N", "Tschechien", "CZ"),
    "ES": ("10YES-REE------0", "Spanien", "ES"),
    "PT": ("10YPT-REN------W", "Portugal", "PT"),
    "IT-North": ("10Y1001A1001A73I", "Italien Nord", "IT"),
    "GR": ("10YGR-HTSO-----Y", "Griechenland", "GR"),
    "RO": ("10YRO-TEL------P", "Rumänien", "RO"),
    "HU": ("10YHU-MAVIR----U", "Ungarn", "HU"),
    "SK": ("10YSK-SEPS-----K", "Slowakei", "SK"),
    "HR": ("10YHR-HEP------M", "Kroatien", "HR"),
    "SI": ("10YSI-ELES-----O", "Slowenien", "SI"),
}

ENTSOE_PSR_MAP = {
    "B01": "biomass",
    "B02": "lignite",
    "B04": "gas",
    "B05": "hard_coal",
    "B06": "oil",
    "B10": "hydro",
    "B11": "hydro",
    "B12": "hydro",
    "B14": "nuclear",
    "B16": "solar",
    "B18": "wind_offshore",
    "B19": "wind_onshore",
}


def http_get(url: str, timeout: int = 18) -> tuple[int, str]:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, ""
    except Exception:
        return -1, ""


def compute_mix_metrics(gen_mw: dict[str, float]) -> dict:
    total = sum(max(0.0, v) for v in gen_mw.values())
    if total <= 0.1:
        return {}
    ren = sum(
        max(0.0, gen_mw.get(k, 0.0))
        for k in ("solar", "wind_onshore", "wind_offshore", "hydro", "biomass")
    )
    cf = ren + max(0.0, gen_mw.get("nuclear", 0.0))
    co2_life = sum(max(0.0, v) * LIFECYCLE_CO2.get(k, 400.0) for k, v in gen_mw.items()) / total
    co2_direct = co2_life * 0.86
    return {
        "co2_lifecycle": round(co2_life, 1),
        "co2_direct": round(co2_direct, 1),
        "ren_pct": round((ren / total) * 100.0, 1),
        "carbon_free_pct": round((cf / total) * 100.0, 1),
    }


def fetch_entsoe_europe(token: str, now_utc: datetime) -> tuple[list[dict], dict]:
    if not token:
        return [], {"source_id": "entsoe", "status": "SKIPPED", "zones_updated": 0, "message": "Kein ENTSOE_API_KEY Secret gesetzt"}

    p_start = (now_utc - timedelta(hours=3)).strftime("%Y%m%d%H00")
    p_end = now_utc.strftime("%Y%m%d%H00")
    zones_out = []
    errors = 0

    for zone_id, (eic, name_de, cc) in ENTSOE_ZONES.items():
        url = (
            f"https://web-api.tp.entsoe.eu/api?securityToken={urllib.parse.quote(token)}"
            f"&documentType=A75&processType=A16&in_Domain={eic}&periodStart={p_start}&periodEnd={p_end}"
        )
        code, xml_body = http_get(url)
        if code != 200 or not xml_body:
            errors += 1
            continue
        gen_mw: dict[str, float] = {}
        try:
            root = ET.fromstring(xml_body)
            for ts in root.iter():
                if ts.tag.endswith("TimeSeries"):
                    psr = None
                    qty = None
                    for child in ts.iter():
                        if child.tag.endswith("psrType") and child.text:
                            psr = child.text.strip()
                        elif child.tag.endswith("quantity") and child.text:
                            qty = float(child.text)
                    if psr in ENTSOE_PSR_MAP and qty is not None:
                        key = ENTSOE_PSR_MAP[psr]
                        gen_mw[key] = gen_mw.get(key, 0.0) + qty
        except Exception:
            errors += 1
            continue

        metrics = compute_mix_metrics(gen_mw)
        if not metrics:
            continue

        # Note: ENTSO-E A44 day-ahead prices are intentionally omitted here to stay 100% inside
        # ENTSO-E's CC BY 4.0 Open Data / Free Re-Use policy (generation mix A75 only).
        zones_out.append({
            "zone_id": zone_id,
            "name_de": name_de,
            "country_code": cc,
            "region": "EUROPE",
            "data_tier": "LIVE",
            "updated_utc": int(now_utc.timestamp()),
            **metrics,
            "spot_eur_mwh": None,
            "source": "ENTSO-E Transparency (CC BY 4.0)",
        })
        time.sleep(0.18)

    status = "OK" if zones_out and errors < 5 else ("PARTIAL" if zones_out else "ERROR")
    return zones_out, {
        "source_id": "entsoe",
        "status": status,
        "zones_updated": len(zones_out),
        "message": f"{len(zones_out)} EU-Zonen geladen ({errors} übersprungen)",
    }


def fetch_uk_neso(now_utc: datetime) -> tuple[list[dict], dict]:
    code, body = http_get("https://api.carbonintensity.org.uk/intensity")
    if code != 200 or not body:
        return [], {"source_id": "uk_neso", "status": "ERROR", "zones_updated": 0, "message": f"HTTP {code}"}
    try:
        data = json.loads(body)["data"][0]["intensity"]
        co2 = data.get("actual") or data.get("forecast")
        gen_code, gen_body = http_get("https://api.carbonintensity.org.uk/generation")
        ren_pct = None
        cf_pct = None
        if gen_code == 200 and gen_body:
            mix = json.loads(gen_body)["data"]["generationmix"]
            by_fuel = {m["fuel"]: float(m["perc"]) for m in mix}
            ren_pct = round(by_fuel.get("wind", 0) + by_fuel.get("solar", 0) + by_fuel.get("hydro", 0) + by_fuel.get("biomass", 0), 1)
            cf_pct = round(ren_pct + by_fuel.get("nuclear", 0), 1)
        zone = {
            "zone_id": "UK",
            "name_de": "Großbritannien",
            "country_code": "GB",
            "region": "EUROPE",
            "data_tier": "LIVE",
            "updated_utc": int(now_utc.timestamp()),
            "co2_lifecycle": float(co2),
            "co2_direct": round(float(co2) * 0.85, 1),
            "ren_pct": ren_pct,
            "carbon_free_pct": cf_pct,
            "source": "UK NESO Carbon Intensity",
        }
        return [zone], {"source_id": "uk_neso", "status": "OK", "zones_updated": 1, "message": "UK Live OK"}
    except Exception as e:
        return [], {"source_id": "uk_neso", "status": "ERROR", "zones_updated": 0, "message": str(e)}


def fetch_energy_charts_fallback(existing_ids: set[str], now_utc: datetime) -> tuple[list[dict], dict]:
    """Fallback for key European zones if ENTSO-E secret is not configured yet."""
    targets = [
        ("DE-LU", "de", "Deutschland / Luxemburg", "DE"),
        ("FR", "fr", "Frankreich", "FR"),
        ("AT", "at", "Österreich", "AT"),
        ("CH", "ch", "Schweiz", "CH"),
        ("NL", "nl", "Niederlande", "NL"),
        ("BE", "be", "Belgien", "BE"),
        ("ES", "es", "Spanien", "ES"),
        ("IT-North", "it", "Italien Nord", "IT"),
        ("PL", "pl", "Polen", "PL"),
        ("DK1", "dk", "Dänemark West (DK1)", "DK"),
        ("NO1", "no", "Norwegen Südost (Oslo)", "NO"),
        ("SE3", "se", "Schweden Stockholm (SE3)", "SE"),
        ("CZ", "cz", "Tschechien", "CZ"),
        ("PT", "pt", "Portugal", "PT"),
    ]
    out = []
    for zid, country, name_de, cc in targets:
        if zid in existing_ids:
            continue
        code, body = http_get(f"https://api.energy-charts.info/signal?country={country}")
        if code == 200 and body:
            try:
                parsed = json.loads(body)
                shares = [s for s in parsed.get("share", []) if s is not None]
                if shares:
                    ren = round(float(shares[-1]), 1)
                    co2_est = round(max(20.0, (100.0 - ren) * 5.8), 1)
                    out.append({
                        "zone_id": zid,
                        "name_de": name_de,
                        "country_code": cc,
                        "region": "EUROPE",
                        "data_tier": "LIVE",
                        "updated_utc": int(now_utc.timestamp()),
                        "co2_lifecycle": co2_est,
                        "co2_direct": round(co2_est * 0.86, 1),
                        "ren_pct": ren,
                        "carbon_free_pct": ren,
                        "source": "Energy-Charts Signal",
                    })
            except Exception:
                pass
        time.sleep(0.6)
    return out, {"source_id": "energy_charts", "status": "OK" if out else "IDLE", "zones_updated": len(out), "message": "Fallback aktiv" if out else "Nicht benötigt"}


US_EIA_REGIONS = [
    ("US48", "USA Gesamt (US48)"),
    ("CAL", "Kalifornien (CAL)"),
    ("TEX", "Texas (ERCOT)"),
    ("NY", "New York (NYISO)"),
    ("FLA", "Florida (FLA)"),
    ("MIDA", "Mid-Atlantic (PJM)"),
    ("MIDW", "Midwest (MISO)"),
    ("CENT", "Central / Wind (SPP)"),
    ("NW", "Northwest / Wasser (NW)"),
    ("SW", "Southwest / Solar (SW)"),
    ("NE", "Neuengland (ISO-NE)"),
    ("CAR", "Carolinas (CAR)"),
    ("SE", "Southeast (SE)"),
    ("TEN", "Tennessee (TVA)"),
]


def _parse_eia_period_utc(period_str: str) -> int | None:
    """Parses EIA hourly period like '2026-12-16T12' into UTC epoch seconds."""
    if not period_str:
        return None
    try:
        clean = period_str.strip()
        if len(clean) == 13 and "T" in clean:
            clean += ":00:00"
        dt = datetime.fromisoformat(clean).replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except Exception:
        return None


def fetch_us_eia_live_and_detail(api_key: str, now_utc: datetime) -> tuple[list[dict], dict | None, dict]:
    """
    Fetches live U.S. hourly generation mix & demand for US48 + 13 major U.S. grid regions
    via EIA Open Data API v2 (Public Domain) in just 2 compact API calls!
    Returns (world_snapshot_zones, us_detail_payload, health_dict).
    """
    if not api_key:
        return [], None, {"source_id": "us_eia", "status": "SKIPPED", "zones_updated": 0, "message": "Kein EIA_API_KEY Secret gesetzt"}

    start_param = (now_utc - timedelta(hours=38)).strftime("%Y-%m-%dT%H")
    resp_facets = "".join(f"&facets[respondent][]={rid}" for rid, _ in US_EIA_REGIONS)

    # 1. Hourly fuel-type generation across US48 + 13 regions (single request, <= 5000 rows)
    fuel_url = (
        f"https://api.eia.gov/v2/electricity/rto/fuel-type-data/data/"
        f"?api_key={urllib.parse.quote(api_key)}"
        f"&frequency=hourly&data[0]=value&start={urllib.parse.quote(start_param)}"
        f"{resp_facets}"
        "&sort[0][column]=period&sort[0][direction]=desc&length=5000"
    )
    code, body = http_get(fuel_url, timeout=28)
    if code != 200 or not body:
        return [], None, {"source_id": "us_eia", "status": "ERROR", "zones_updated": 0, "message": f"HTTP {code}"}

    # 2. Optional hourly regional demand (load in MW) in 1 compact request
    demand_by_region_ts: dict[str, dict[int, float]] = {}
    dem_url = (
        f"https://api.eia.gov/v2/electricity/rto/region-data/data/"
        f"?api_key={urllib.parse.quote(api_key)}"
        f"&frequency=hourly&data[0]=value&start={urllib.parse.quote(start_param)}"
        f"&facets[type][]=D{resp_facets}"
        "&sort[0][column]=period&sort[0][direction]=desc&length=1000"
    )
    d_code, d_body = http_get(dem_url, timeout=22)
    if d_code == 200 and d_body:
        try:
            for r in json.loads(d_body).get("response", {}).get("data", []):
                rid = str(r.get("respondent", "")).upper()
                ts = _parse_eia_period_utc(str(r.get("period", "")))
                val = float(r.get("value") or 0.0)
                if rid and ts and val > 0:
                    demand_by_region_ts.setdefault(rid, {})[ts] = val
        except Exception:
            pass

    try:
        rows = json.loads(body).get("response", {}).get("data", [])
        if not rows:
            return [], None, {"source_id": "us_eia", "status": "ERROR", "zones_updated": 0, "message": "Keine EIA-Zeilen"}

        eia_map = {
            "SUN": "solar",
            "WND": "wind_onshore",
            "WAT": "hydro",
            "NUC": "nuclear",
            "NG": "gas",
            "COL": "hard_coal",
            "OIL": "oil",
            "OTH": "other",
        }

        # Group by region -> timestamp -> fuel buckets
        by_region: dict[str, dict[int, dict[str, float]]] = {}
        latest_period_str = ""
        for r in rows:
            rid = str(r.get("respondent", "")).upper()
            p_str = str(r.get("period", ""))
            ts = _parse_eia_period_utc(p_str)
            ft = str(r.get("fueltype", "")).upper()
            val = float(r.get("value") or 0.0)
            if not rid or not ts or ft not in eia_map:
                continue
            if rid == "US48" and not latest_period_str:
                latest_period_str = p_str
            slot = by_region.setdefault(rid, {}).setdefault(ts, {})
            k = eia_map[ft]
            slot[k] = slot.get(k, 0.0) + max(0.0, val)

        regions_out = []
        us48_world_zone = None

        for rid, name_de in US_EIA_REGIONS:
            ts_map = by_region.get(rid, {})
            if not ts_map:
                continue
            sorted_ts = sorted(ts_map.keys())[-36:]
            gen_list = []
            latest_gen_dict: dict[str, float] = {}
            for ts in sorted_ts:
                g = ts_map[ts]
                sol = g.get("solar", 0.0)
                won = g.get("wind_onshore", 0.0)
                hyd = g.get("hydro", 0.0)
                nuc = g.get("nuclear", 0.0)
                gas = g.get("gas", 0.0)
                hc = g.get("hard_coal", 0.0)
                oil = g.get("oil", 0.0)
                oth = g.get("other", 0.0)
                tot_gen = sol + won + hyd + nuc + gas + hc + oil + oth
                if tot_gen <= 10.0:
                    continue
                load_mw = demand_by_region_ts.get(rid, {}).get(ts, tot_gen)
                res_mw = max(0.0, load_mw - sol - won)
                ren_pct = round(((sol + won + hyd) / tot_gen) * 100.0, 1)
                gen_list.append({
                    "ts": ts,
                    "sol": round(sol, 1),
                    "won": round(won, 1),
                    "hyd": round(hyd, 1),
                    "nuc": round(nuc, 1),
                    "gas": round(gas, 1),
                    "hc": round(hc, 1),
                    "oil": round(oil, 1),
                    "oth": round(oth, 1),
                    "load": round(load_mw, 1),
                    "res": round(res_mw, 1),
                    "ren": ren_pct,
                })
                latest_gen_dict = g

            if not gen_list:
                continue
            metrics = compute_mix_metrics(latest_gen_dict)
            if not metrics:
                continue

            regions_out.append({
                "id": rid,
                "name_de": name_de,
                "updated_utc": sorted_ts[-1],
                **metrics,
                "generation": gen_list,
            })

            if rid == "US48":
                us48_world_zone = {
                    "zone_id": "US",
                    "name_de": "USA (US48 Live)",
                    "country_code": "US",
                    "region": "GLOBAL",
                    "data_tier": "LIVE",
                    "updated_utc": int(now_utc.timestamp()),
                    **metrics,
                    "source": "U.S. EIA Open Data (Public Domain)",
                }

        if not us48_world_zone:
            return [], None, {"source_id": "us_eia", "status": "ERROR", "zones_updated": 0, "message": "US48 Mix leer"}

        us_detail = {
            "generated_at_utc": int(now_utc.timestamp()),
            "source": "U.S. EIA Open Data API v2 (Public Domain)",
            "regions": regions_out,
        }
        return [us48_world_zone], us_detail, {
            "source_id": "us_eia",
            "status": "OK",
            "zones_updated": len(regions_out),
            "message": f"US48 + {max(0, len(regions_out) - 1)} US-Regionen Live ({latest_period_str})",
        }
    except Exception as e:
        return [], None, {"source_id": "us_eia", "status": "ERROR", "zones_updated": 0, "message": str(e)}


def fetch_open_meteo_wind_solar_grid(now_utc: datetime) -> tuple[list[dict], dict]:
    """Fetches a richer European + global Open-Meteo wind vector & solar grid (CC BY 4.0)."""
    eu_lats = [36, 40, 44, 48, 52, 56, 60, 64, 68]
    eu_lons = [-10, -4, 2, 8, 14, 20, 26, 32]
    coords = [(la, lo) for la in eu_lats for lo in eu_lons]
    # Add coarse global sample points for World view overlays
    for la in (-35, -10, 15, 40, 60):
        for lo in (-120, -70, -20, 45, 90, 135):
            coords.append((la, lo))
    lat_str = ",".join(str(c[0]) for c in coords)
    lon_str = ",".join(str(c[1]) for c in coords)
    url = (
        f"https://api.open-meteo.com/v1/forecast?latitude={lat_str}&longitude={lon_str}"
        "&current=wind_speed_100m,wind_direction_100m,shortwave_radiation&wind_speed_unit=ms"
    )
    code, body = http_get(url)
    if code != 200 or not body:
        return [], {"source_id": "open_meteo_grid", "status": "ERROR", "zones_updated": 0, "message": f"HTTP {code}"}

    try:
        items = json.loads(body)
        if isinstance(items, dict):
            items = [items]
        points = []
        for idx, item in enumerate(items):
            cur = item.get("current", {})
            spd = float(cur.get("wind_speed_100m") or 0.0)
            deg = float(cur.get("wind_direction_100m") or 270.0)
            rad_wm2 = float(cur.get("shortwave_radiation") or 0.0)
            rad = math.radians(deg)
            # Meteorological direction -> vector (u east, v north)
            u = round(-spd * math.sin(rad), 2)
            v = round(-spd * math.cos(rad), 2)
            la, lo = coords[idx]
            points.append({"lat": la, "lon": lo, "u": u, "v": v, "solar": round(rad_wm2, 1)})
        return points, {"source_id": "open_meteo_grid", "status": "OK", "zones_updated": len(points), "message": f"{len(points)} Wetter-Gitterpunkte"}
    except Exception as e:
        return [], {"source_id": "open_meteo_grid", "status": "ERROR", "zones_updated": 0, "message": str(e)}


def fetch_de_lu_detail(now_utc: datetime) -> tuple[dict | None, dict]:
    """
    Aggregates DE-LU 15-min prices (yesterday..tomorrow), 48h generation mix,
    cross-border flows, installed power, and 5-day DE weather forecast into a single
    ~35 KB JSON so mobile clients only need 1 GitHub request instead of 5 direct API calls.
    """
    start_iso = (now_utc - timedelta(days=1)).strftime("%Y-%m-%d")
    end_price_iso = (now_utc + timedelta(days=2)).strftime("%Y-%m-%d")
    end_gen_iso = (now_utc + timedelta(days=1)).strftime("%Y-%m-%d")

    prices_out: list[dict] = []
    gen_out: list[dict] = []
    flows_out: list[dict] = []
    installed_out: list[dict] = []
    weather_out: list[dict] = []

    # 1. DE-LU Prices (Energy-Charts -> aWATTar fallback)
    p_code, p_body = http_get(f"https://api.energy-charts.info/price?bzn=DE-LU&start={start_iso}&end={end_price_iso}")
    if p_code == 200 and p_body:
        try:
            pr = json.loads(p_body)
            ts_arr = pr.get("unix_seconds", [])
            val_arr = pr.get("price", [])
            interval_min = 15
            if len(ts_arr) >= 2:
                d = int((ts_arr[1] - ts_arr[0]) // 60)
                if 5 <= d <= 60:
                    interval_min = d
            for ts, val in zip(ts_arr, val_arr):
                if val is not None:
                    prices_out.append({"ts": int(ts), "spot": round(float(val), 2), "min": interval_min})
        except Exception:
            pass

    if not prices_out:
        now_ms = int(now_utc.timestamp() * 1000)
        aw_code, aw_body = http_get(
            f"https://api.awattar.de/v1/marketdata?start={now_ms - 86400000}&end={now_ms + 172800000}"
        )
        if aw_code == 200 and aw_body:
            try:
                for item in json.loads(aw_body).get("data", []):
                    s_sec = int(item["start_timestamp"] // 1000)
                    e_sec = int(item["end_timestamp"] // 1000)
                    prices_out.append({
                        "ts": s_sec,
                        "spot": round(float(item["marketprice"]), 2),
                        "min": max(15, min(60, (e_sec - s_sec) // 60)),
                    })
            except Exception:
                pass

    # 2. DE-LU Public Power Mix (48h)
    g_code, g_body = http_get(f"https://api.energy-charts.info/public_power?country=de&start={start_iso}&end={end_gen_iso}")
    if g_code == 200 and g_body:
        try:
            gr = json.loads(g_body)
            ts_arr = gr.get("unix_seconds", [])
            n = len(ts_arr)
            buckets = {k: [0.0] * n for k in (
                "solar", "wind_on", "wind_off", "hydro", "biomass", "nuclear",
                "gas", "hard_coal", "lignite", "oil", "storage", "net_import", "load", "residual"
            )}
            ren_share: list[float | None] = [None] * n
            for pt in gr.get("production_types", []):
                name = str(pt.get("name", "")).lower()
                data = pt.get("data", [])
                lim = min(n, len(data))
                target = None
                if "solar" in name:
                    target = "solar"
                elif "wind offshore" in name:
                    target = "wind_off"
                elif "wind onshore" in name or name == "wind":
                    target = "wind_on"
                elif "pumped storage consumption" in name or "pumped storage charging" in name:
                    target = "storage"
                elif "hydro" in name:
                    target = "hydro"
                elif "biomass" in name or "geothermal" in name:
                    target = "biomass"
                elif "nuclear" in name:
                    target = "nuclear"
                elif "fossil gas" in name or "natural gas" in name:
                    target = "gas"
                elif "hard coal" in name:
                    target = "hard_coal"
                elif "brown coal" in name or "lignite" in name:
                    target = "lignite"
                elif "oil" in name:
                    target = "oil"
                elif "cross border electricity trading" in name:
                    target = "net_import"
                elif name == "load":
                    target = "load"
                elif "residual load" in name:
                    target = "residual"
                elif "renewable share of load" in name:
                    for i in range(lim):
                        if data[i] is not None:
                            ren_share[i] = round(float(data[i]), 1)
                if target:
                    arr = buckets[target]
                    for i in range(lim):
                        if data[i] is not None:
                            arr[i] += float(data[i])
            # Keep every 4th point (hourly) for older slots and full 15-min for last 12h to keep file ultra-compact
            recent_cut = max(0, n - 48)
            for i in range(n):
                if i < recent_cut and i % 4 != 0:
                    continue
                lo_v = round(buckets["load"][i], 1)
                rl_v = round(buckets["residual"][i], 1)
                if rl_v <= 0.1 and lo_v > 0.0:
                    rl_v = round(max(0.0, lo_v - buckets["solar"][i] - buckets["wind_on"][i] - buckets["wind_off"][i]), 1)
                gen_out.append({
                    "ts": int(ts_arr[i]),
                    "so": round(buckets["solar"][i], 1),
                    "wo": round(buckets["wind_on"][i], 1),
                    "wf": round(buckets["wind_off"][i], 1),
                    "hy": round(buckets["hydro"][i], 1),
                    "bi": round(buckets["biomass"][i], 1),
                    "nu": round(buckets["nuclear"][i], 1),
                    "ga": round(buckets["gas"][i], 1),
                    "hc": round(buckets["hard_coal"][i], 1),
                    "li": round(buckets["lignite"][i], 1),
                    "oi": round(buckets["oil"][i], 1),
                    "st": round(buckets["storage"][i], 1),
                    "im": round(buckets["net_import"][i], 1),
                    "lo": lo_v,
                    "rl": rl_v,
                    "rs": ren_share[i],
                })
        except Exception:
            pass

    # 3. DE Cross-Border Flows (cbpf)
    f_code, f_body = http_get("https://api.energy-charts.info/cbpf?country=de")
    if f_code == 200 and f_body:
        try:
            fr = json.loads(f_body)
            ts_list = fr.get("unix_seconds", [])
            latest_ts = int(ts_list[-1]) if ts_list else int(now_utc.timestamp())
            for c in fr.get("countries", []):
                cname = str(c.get("name", ""))
                if cname.lower() == "sum":
                    continue
                vals = [v for v in c.get("data", []) if v is not None]
                if not vals:
                    continue
                raw = float(vals[-1])
                mw = round(raw * 1000.0 if abs(raw) < 30.0 else raw, 1)
                if mw >= 0:
                    flows_out.append({"from": cname, "to": "DE-LU", "ts": latest_ts, "mw": mw})
                else:
                    flows_out.append({"from": "DE-LU", "to": cname, "ts": latest_ts, "mw": abs(mw)})
        except Exception:
            pass

    # 4. DE Installed Capacity (pick latest ACTUAL year <= current year, NOT 2030/2035 targets!)
    c_code, c_body = http_get("https://api.energy-charts.info/installed_power?country=de&time_step=yearly")
    if c_code == 200 and c_body:
        try:
            cr = json.loads(c_body)
            years = cr.get("time", [])
            if years:
                cur_year = now_utc.year
                target_idx = 0
                target_yr = cur_year
                for idx, y_raw in enumerate(years):
                    try:
                        y_int = int(str(y_raw)[:4])
                        if y_int <= cur_year:
                            target_idx = idx
                            target_yr = y_int
                    except Exception:
                        pass
                mapped: dict[str, float] = {}
                for pt in cr.get("production_types", []):
                    nm = str(pt.get("name", "")).lower()
                    vals = pt.get("data", [])
                    if target_idx >= len(vals) or vals[target_idx] is None:
                        continue
                    v_gw = float(vals[target_idx])
                    if v_gw <= 0.01:
                        continue
                    mw = v_gw * 1000.0
                    key = None
                    if "solar" in nm:
                        key = "solar"
                    elif "wind offshore" in nm:
                        key = "wind_offshore"
                    elif "wind onshore" in nm or nm == "wind":
                        key = "wind_onshore"
                    elif "hydro" in nm and "pumped" not in nm:
                        key = "hydro"
                    elif "biomass" in nm:
                        key = "biomass"
                    elif "nuclear" in nm:
                        key = "nuclear"
                    elif "gas" in nm:
                        key = "gas"
                    elif "hard coal" in nm:
                        key = "hard_coal"
                    elif "lignite" in nm or "brown coal" in nm:
                        key = "lignite"
                    elif "oil" in nm:
                        key = "oil"
                    if key:
                        mapped[key] = mapped.get(key, 0.0) + mw
                for k, v in mapped.items():
                    installed_out.append({"year": target_yr, "key": k, "mw": round(v, 1)})
        except Exception:
            pass

    # 5. DE 5-day hourly Open-Meteo weather (for 72h price trend + PV planner)
    w_code, w_body = http_get(
        "https://api.open-meteo.com/v1/forecast?latitude=51.1657&longitude=10.4515"
        "&hourly=wind_speed_100m,shortwave_radiation,temperature_2m&wind_speed_unit=ms&timezone=UTC&forecast_days=5"
    )
    if w_code == 200 and w_body:
        try:
            h = json.loads(w_body).get("hourly", {})
            times = h.get("time", [])
            winds = h.get("wind_speed_100m", [])
            rads = h.get("shortwave_radiation", [])
            temps = h.get("temperature_2m", [])
            for i in range(min(len(times), len(winds), len(rads))):
                dt = datetime.fromisoformat(times[i]).replace(tzinfo=timezone.utc)
                weather_out.append({
                    "ts": int(dt.timestamp()),
                    "w": round(float(winds[i] or 0.0), 1),
                    "s": round(float(rads[i] or 0.0), 1),
                    "t": round(float(temps[i] or 10.0), 1) if i < len(temps) else 10.0,
                })
        except Exception:
            pass

    if not prices_out and not gen_out:
        return None, {"source_id": "de_lu_detail", "status": "ERROR", "zones_updated": 0, "message": "Keine DE-LU Detaildaten"}

    detail = {
        "generated_at_utc": int(now_utc.timestamp()),
        "zone": "DE-LU",
        "prices": prices_out,
        "generation": gen_out,
        "flows": flows_out,
        "installed": installed_out,
        "weather": weather_out,
    }
    return detail, {
        "source_id": "de_lu_detail",
        "status": "OK",
        "zones_updated": 1,
        "message": f"{len(prices_out)} Preise, {len(gen_out)} Mix-Slots",
    }


def main():
    now_utc = datetime.now(timezone.utc)
    entsoe_key = os.environ.get("ENTSOE_API_KEY", "").strip()
    eia_key = os.environ.get("EIA_API_KEY", "").strip()

    all_zones: list[dict] = []
    source_health: list[dict] = []

    eu_zones, eu_health = fetch_entsoe_europe(entsoe_key, now_utc)
    all_zones.extend(eu_zones)
    source_health.append(eu_health)

    uk_zones, uk_health = fetch_uk_neso(now_utc)
    all_zones.extend(uk_zones)
    source_health.append(uk_health)

    us_zones, us_detail, us_health = fetch_us_eia_live_and_detail(eia_key, now_utc)
    all_zones.extend(us_zones)
    source_health.append(us_health)

    existing_ids = {z["zone_id"] for z in all_zones}
    ec_zones, ec_health = fetch_energy_charts_fallback(existing_ids, now_utc)
    all_zones.extend(ec_zones)
    source_health.append(ec_health)

    grid_points, grid_health = fetch_open_meteo_wind_solar_grid(now_utc)
    source_health.append(grid_health)

    de_detail, de_health = fetch_de_lu_detail(now_utc)
    source_health.append(de_health)

    snapshot = {
        "meta": {
            "generated_at_utc": int(now_utc.timestamp()),
            "generated_at": now_utc.isoformat(),
            "pipeline_version": "1.2",
            "live_zones_count": len(all_zones),
            "sources": source_health,
        },
        "zones": all_zones,
        "flows": de_detail["flows"] if de_detail else [],
    }

    (OUT_DIR / "world_snapshot.json").write_text(
        json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    (OUT_DIR / "wind_solar_grid.json").write_text(
        json.dumps(
            {"generated_at_utc": int(now_utc.timestamp()), "points": grid_points},
            separators=(",", ":"),
        ),
        encoding="utf-8",
    )
    if de_detail:
        (OUT_DIR / "de_lu_detail.json").write_text(
            json.dumps(de_detail, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
    if us_detail:
        (OUT_DIR / "us_detail.json").write_text(
            json.dumps(us_detail, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
    print(f"Snapshot generated: {len(all_zones)} live zones, {len(grid_points)} grid points, de_detail={'OK' if de_detail else 'NONE'}, us_regions={len(us_detail['regions']) if us_detail else 0}.")


if __name__ == "__main__":
    main()
