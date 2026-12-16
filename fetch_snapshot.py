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

        # Also fetch current spot price (A44)
        spot_val = None
        p_url = (
            f"https://web-api.tp.entsoe.eu/api?securityToken={urllib.parse.quote(token)}"
            f"&documentType=A44&in_Domain={eic}&out_Domain={eic}&periodStart={p_start}&periodEnd={p_end}"
        )
        p_code, p_xml = http_get(p_url)
        if p_code == 200 and p_xml:
            try:
                p_root = ET.fromstring(p_xml)
                prices = [float(el.text) for el in p_root.iter() if el.tag.endswith("price.amount") and el.text]
                if prices:
                    spot_val = round(prices[-1], 2)
            except Exception:
                pass

        zones_out.append({
            "zone_id": zone_id,
            "name_de": name_de,
            "country_code": cc,
            "region": "EUROPE",
            "data_tier": "LIVE",
            "updated_utc": int(now_utc.timestamp()),
            **metrics,
            "spot_eur_mwh": spot_val,
            "source": "ENTSO-E Transparency",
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


def fetch_open_meteo_wind_solar_grid(now_utc: datetime) -> tuple[list[dict], dict]:
    """Fetches a compact 6x7 European wind vector & solar radiation grid via Open-Meteo (1 batch call)."""
    lats = [38, 43, 48, 53, 58, 64]
    lons = [-8, 0, 8, 16, 24, 32]
    coords = [(la, lo) for la in lats for lo in lons]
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


def main():
    now_utc = datetime.now(timezone.utc)
    entsoe_key = os.environ.get("ENTSOE_API_KEY", "").strip()

    all_zones: list[dict] = []
    source_health: list[dict] = []

    eu_zones, eu_health = fetch_entsoe_europe(entsoe_key, now_utc)
    all_zones.extend(eu_zones)
    source_health.append(eu_health)

    uk_zones, uk_health = fetch_uk_neso(now_utc)
    all_zones.extend(uk_zones)
    source_health.append(uk_health)

    existing_ids = {z["zone_id"] for z in all_zones}
    ec_zones, ec_health = fetch_energy_charts_fallback(existing_ids, now_utc)
    all_zones.extend(ec_zones)
    source_health.append(ec_health)

    grid_points, grid_health = fetch_open_meteo_wind_solar_grid(now_utc)
    source_health.append(grid_health)

    snapshot = {
        "meta": {
            "generated_at_utc": int(now_utc.timestamp()),
            "generated_at": now_utc.isoformat(),
            "pipeline_version": "1.0",
            "live_zones_count": len(all_zones),
            "sources": source_health,
        },
        "zones": all_zones,
        "flows": [],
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
    print(f"Snapshot generated: {len(all_zones)} live zones, {len(grid_points)} grid points.")


if __name__ == "__main__":
    main()
