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
import base64
import csv
import io
import json
import math
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

OUT_DIR = Path("out")
OUT_DIR.mkdir(parents=True, exist_ok=True)
PREV_DIR = Path("prev")

USER_AGENT = "ReGrid-Snapshot-Pipeline/1.0 (+https://github.com/regrid-app)"

APP_RELEASE_MANIFEST = {
    "version_code": 27,
    "version_name": "1.15.2",
    "released_date": "2026-12-17",
    "releases": [
        {
            "code": 27,
            "name": "1.15.2",
            "date": "2026-12-17",
            "notes": [
                "Neues 4×2 Widget „Grünstrom & CO₂-Ladefenster“ im Verbraucher-Tipp-Stil mit 24h-CO₂-/Grünstrom-Verlauf & bestem Ladefenster",
                "PV-Prognose-Widget repariert (goAsync + SQLite-Wettercache + Tarif-PV-Fallback für sofortige Kurve & Werte)",
                "Strommix & CO₂ im kompakten 4×1-Leistenformat; Heimat-Grünstrom sauber auf das 2×2-Ring-Format fokussiert",
            ],
        },
        {
            "code": 26,
            "name": "1.15.1",
            "date": "2026-12-17",
            "notes": [
                "Homescreen-Widgets komplett neu aufgebaut: gestochen scharfe native Systemschrift, keine Streckung & keine Kanten-Linien",
                "Heimat-Grünstrom-Widget mit perfekt rundem Ring-Tacho, konkreter Ladezeit-Empfehlung & 24h-Balken im breiten Format",
                "Strommix-Widget mit sauberer Mix-Leiste + farbiger Prozent-Legende; Preis- & PV-Widget ohne Text-Überschneidung",
                "PV-Standortsuche streng auf Deutschland (alle DE-PLZs) + Erklärungen & Standardwerte für WR-Limit und Systemverluste",
            ],
        },
        {
            "code": 25,
            "name": "1.15.0",
            "date": "2026-12-17",
            "notes": [
                "Multi-PV-Anlagen-Manager (Planer → Meine PV-Anlagen): Beliebige Anlagen & Dachseiten (Ost/West/Süd + Neigung), 48h-Prognose & Tages-Kalibrierung",
                "Komplett neu gestaltete, größenadaptive Homescreen-Widgets mit Grafiken, Stand-Zeitstempel & direktem ↻ Refresh",
                "Regionale Grünstrom- & Lade-Ampel als Widget (Ring-Tacho + 24h-Prognose rein nach CO₂/Grünstrom) sowie neues PV-Ertrags-Widget",
                "15-Minuten-Widget-Aktualisierung, bereinigter Diagnose-Check & sofort aktueller Versionsverlauf in der App",
            ],
        },
        {
            "code": 24,
            "name": "1.14.4",
            "date": "2026-12-17",
            "notes": [
                "Schneller 2-Minuten-Cooldown & direkte SMARD-Umschaltung im Direktmodus bei externen Server-Störungen (HTTP 502–504)",
                "Paralleler SMARD-Strommix-Fallback (inkl. Speicher & EE-Anteil) bei Energy-Charts-Ausfällen",
                "Verständlichere Status-Meldung in der API-Diagnose & entspanntere 4h-Toleranz für GitHub DE-LU",
            ],
        },
        {
            "code": 23,
            "name": "1.14.3",
            "date": "2026-12-17",
            "notes": [
                "Karten-Ranking merkt sich beim Zurückgehen jetzt exakt deinen Tab, Filter & die Zonen-Ansicht",
                "Sauberes Ranking mit dynamischer Platz-Nummer (#1, #2, …) ohne leere Länder-Zeilen + ct/kWh & €/MWh Anzeige",
                "Weltweite Live-Börsenpreise für Australien (NEM), Neuseeland & Kanada (Ontario) direkt im Welt-Ranking",
                "Automatisches Update-Popup beim App-Start & direkter APK-Download-Button in den Einstellungen",
            ],
        },
        {
            "code": 22,
            "name": "1.14.2",
            "date": "2026-12-17",
            "notes": [
                "Live-Börsenpreise jetzt auch für Großbritannien (Elexon BMRS · £/MWh & EUR) und Irland (SEMOpx Day-Ahead) inkl. Europa-Ranking",
                "Welt-Archiv wächst jetzt bis auf 365 Tage Tagesbilanz (+ 7 Tage stündlich) inkl. UK sowie 7-Tage-Sofort-Puffer für Deutschland",
                "Kompakte Datum-Zeitreise-Leiste (< 📅 Datum >) für weltweite Live-Länder + Füllhinweis bei neuen 24h-Preiskurven",
                "Vollständiger Smart-Prefetch beim App-Start (inkl. 50-Hz-Netzfrequenz, Regelzonen, US-Netze & PLZ-Karte) + Grenzfluss-Hinweis",
            ],
        },
        {
            "code": 21,
            "name": "1.14.1",
            "date": "2026-12-17",
            "notes": [
                "Transparente Preis-Aufschlüsselung direkt über jeder Strompreis-Grafik (Börse netto vs. Abgaben/Netzentgelte/MwSt. vs. Endpreis)",
                "Saubere Y-Achsen-Skalierung für ausländische Strompreis-Diagramme & Erklärung zu DE-Endpreis vs. EU-Ranking",
                "Direkter „Nach Updates suchen“-Button in den Einstellungen & sofortiger Update-Check bei Systemprüfung",
                "Bugfixes: Länder-spezifischer CSV-Export, Welt-Archiv-KPI-Sync, Reisemodus-Tarif-Fix & EZB-Lizenzhinweis",
            ],
        },
        {
            "code": 20,
            "name": "1.14.0",
            "date": "2026-12-17",
            "notes": [
                "Alle 35 europäischen Strompreiszonen laden jetzt sofort im reinen Börsenpreis (ohne deutsche Netzentgelt-Verzerrung) inkl. Vergleich zu Deutschland",
                "Europa-Preis-Ranking mit Platzierungsnummer (#1–#35) in der Statistik & Detailansicht",
                "Live-Börsenpreise in Landeswährung & ct/kWh (€) jetzt auch für Australien (NEM), Neuseeland & Kanada (Ontario)",
                "Rollierendes 30-Tage-Archiv für weltweite Live-Länder (USA, Australien, Kanada, Brasilien, Argentinien, Neuseeland, Taiwan)",
                "Persistenter 7-Tage-MaStR-Cache für PLZ & Landkreise (alte Werte erscheinen sofort und aktualisieren im Hintergrund ab > 7 Tagen)",
                "Preis-Spread & Volatilität, 5-Tage-Preisschock-/Dunkelflauten-Risiko-Score, Live-Grenzfluss-CO₂-Effekt & Prognose-Treffsicherheit",
            ],
        },
        {
            "code": 19,
            "name": "1.13.0",
            "date": "2026-12-17",
            "notes": [
                "Zeitreise-Modus für Strompreis, CO₂-Verlauf & Strommix (ab 01.01.2018) im Dashboard & auf der Karte",
                "Tages-Vergleichs-Badge (% günstiger & grüner im Vergleich zum 30-Tage-Schnitt)",
                "Länder-Favoriten zum Anpinnen direkt über der Karte",
                "Merit-Order-Analyse unter Statistik (Zusammenhang Erneuerbare % ↔ Strompreis)",
                "Sauber beschrifteter PNG-Bildexport für Preis-, CO₂- & Länder-Diagramme",
                "Smart-Prefetch der GitHub-Feeds + optionale 1×/Tag Offline-Archivierung",
                "Aufgeräumte Lizenzübersicht & automatische Update-Info mit Changelog in den Einstellungen",
            ],
        },
        {
            "code": 18,
            "name": "1.12.0",
            "date": "2026-12-17",
            "notes": [
                "177 Länder-Energieprofile inkl. Jahres-Strommix, Pro-Kopf-Verbrauch & 10-Jahres-Energiewende-Diagramm",
                "Neue globale Live-Daten: Argentinien (CAMMESA), Brasilien (5 Teilnetze ONS) & Neuseeland (em6)",
                "CO₂-Verlauf reagiert direkt auf Produktion ↔ Verbrauch (1-Hop)",
                "Weltkarte-Antippen für Australien, Kanada & Taiwan sowie Luxemburg-Trennung in Statistik → Handel behoben",
            ],
        },
        {
            "code": 17,
            "name": "1.11.0",
            "date": "2026-12-17",
            "notes": [
                "Interaktives CO₂-Verlaufsdiagramm (24h Vergangenheit + bis zu 72h Prognose)",
                "Zwei echte Umschalter für Lifecycle/Direkt & Produktion/Verbrauch inkl. Erklärung",
                "Vollständige Zeitraum- und Achsenbeschriftungen in der Preis-Statistik",
            ],
        },
    ],
}

# IPCC AR5/AR6 median lifecycle factors (gCO2eq/kWh)
LIFECYCLE_CO2 = {
    "solar": 45.0,
    "wind_onshore": 11.0,
    "wind_offshore": 12.0,
    "hydro": 24.0,
    "biomass": 230.0,
    "geothermal": 38.0,
    "other_ren": 35.0,
    "nuclear": 12.0,
    "gas": 490.0,
    "hard_coal": 820.0,
    "lignite": 1050.0,
    "oil": 650.0,
    "other": 420.0,
}

# Direct stack/combustion emission factors only (gCO2eq/kWh, matches Co2Calculator.kt!)
DIRECT_CO2 = {
    "solar": 0.0,
    "wind_onshore": 0.0,
    "wind_offshore": 0.0,
    "hydro": 0.0,
    "biomass": 0.0,
    "geothermal": 0.0,
    "other_ren": 0.0,
    "nuclear": 0.0,
    "gas": 370.0,
    "hard_coal": 760.0,
    "lignite": 980.0,
    "oil": 580.0,
    "other": 350.0,
}

# ENTSO-E Area EIC codes for major European bidding zones (strictly CC BY 4.0 generation A75!)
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
    "NO3": ("10YNO-3--------J", "Norwegen Mitte", "NO"),
    "NO4": ("10YNO-4--------9", "Norwegen Nord", "NO"),
    "NO5": ("10Y1001A1001A48H", "Norwegen West (Bergen)", "NO"),
    "SE1": ("10Y1001A1001A44P", "Schweden Nord (SE1)", "SE"),
    "SE2": ("10Y1001A1001A45N", "Schweden Mitte (SE2)", "SE"),
    "SE3": ("10Y1001A1001A46L", "Schweden Stockholm (SE3)", "SE"),
    "SE4": ("10Y1001A1001A47J", "Schweden Süd (SE4)", "SE"),
    "FI": ("10YFI-1--------U", "Finnland", "FI"),
    "IE": ("10YIE-1001A00010", "Irland", "IE"),
    "PL": ("10YPL-AREA-----S", "Polen", "PL"),
    "CZ": ("10YCZ-CEPS-----N", "Tschechien", "CZ"),
    "ES": ("10YES-REE------0", "Spanien", "ES"),
    "PT": ("10YPT-REN------W", "Portugal", "PT"),
    "IT-North": ("10Y1001A1001A73I", "Italien Nord", "IT"),
    "IT-South": ("10Y1001A1001A788", "Italien Süd", "IT"),
    "GR": ("10YGR-HTSO-----Y", "Griechenland", "GR"),
    "RO": ("10YRO-TEL------P", "Rumänien", "RO"),
    "BG": ("10YCA-BULGARIA-R", "Bulgarien", "BG"),
    "RS": ("10YCS-SERBIATSOV", "Serbien", "RS"),
    "HU": ("10YHU-MAVIR----U", "Ungarn", "HU"),
    "SK": ("10YSK-SEPS-----K", "Slowakei", "SK"),
    "HR": ("10YHR-HEP------M", "Kroatien", "HR"),
    "SI": ("10YSI-ELES-----O", "Slowenien", "SI"),
    "EE": ("10Y1001A1001A39I", "Estland", "EE"),
    "LV": ("10YLV-1001A00074", "Lettland", "LV"),
    "LT": ("10YLT-1001A0008Q", "Litauen", "LT"),
    "BA": ("10YBA-JPCC-----D", "Bosnien und Herzegowina", "BA"),
    "ME": ("10YCS-CG-TSO---S", "Montenegro", "ME"),
    "MK": ("10YMK-MEPSO----8", "Nordmazedonien", "MK"),
    "MD": ("10Y1001A1001A990", "Moldau", "MD"),
    "XK": ("10Y1001C--00100H", "Kosovo", "XK"),
    "GE": ("10Y1001A1001B012", "Georgien", "GE"),
}

ENTSOE_PSR_MAP = {
    "B01": "biomass",
    "B02": "lignite",
    "B04": "gas",
    "B05": "hard_coal",
    "B06": "oil",
    "B09": "geothermal",
    "B10": "hydro",
    "B11": "hydro",
    "B12": "hydro",
    "B14": "nuclear",
    "B15": "other_ren",
    "B16": "solar",
    "B17": "biomass",
    "B18": "wind_offshore",
    "B19": "wind_onshore",
    "B20": "other",
}


_EC_LOCK = threading.Lock()
_EC_OUTAGE_STREAK = 0


def ec_is_down() -> bool:
    with _EC_LOCK:
        return _EC_OUTAGE_STREAK >= 2


def http_get_bytes(url: str, timeout: int = 18, headers: dict | None = None) -> tuple[int, bytes]:
    global _EC_OUTAGE_STREAK
    is_ec = "api.energy-charts.info" in url
    if is_ec and ec_is_down():
        return 503, b""
    hdrs = {"User-Agent": USER_AGENT}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if is_ec:
                with _EC_LOCK:
                    _EC_OUTAGE_STREAK = 0
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        if is_ec and e.code in (502, 503, 504):
            with _EC_LOCK:
                _EC_OUTAGE_STREAK += 1
        return e.code, b""
    except Exception:
        if is_ec:
            with _EC_LOCK:
                _EC_OUTAGE_STREAK += 1
        return -1, b""


def http_get(url: str, timeout: int = 18, headers: dict | None = None) -> tuple[int, str]:
    code, raw = http_get_bytes(url, timeout=timeout, headers=headers)
    return code, raw.decode("utf-8", errors="replace") if raw else ""


def http_post_form(url: str, form_dict: dict[str, str], headers: dict | None = None, timeout: int = 15) -> tuple[int, str]:
    hdrs = {"User-Agent": USER_AGENT, "Content-Type": "application/x-www-form-urlencoded"}
    if headers:
        hdrs.update(headers)
    data = urllib.parse.urlencode(form_dict).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=hdrs, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, ""
    except Exception:
        return -1, ""


def dominant_source_from_mix(gen_mw: dict[str, float]) -> str | None:
    grouped = {
        "solar": max(0.0, gen_mw.get("solar", 0.0)),
        "wind": max(0.0, gen_mw.get("wind_onshore", 0.0)) + max(0.0, gen_mw.get("wind_offshore", 0.0)),
        "hydro": max(0.0, gen_mw.get("hydro", 0.0)),
        "nuclear": max(0.0, gen_mw.get("nuclear", 0.0)),
        "gas": max(0.0, gen_mw.get("gas", 0.0)),
        "coal": max(0.0, gen_mw.get("hard_coal", 0.0)) + max(0.0, gen_mw.get("lignite", 0.0)),
        "biomass": max(0.0, gen_mw.get("biomass", 0.0)),
        "oil": max(0.0, gen_mw.get("oil", 0.0)),
    }
    best_k, best_v = max(grouped.items(), key=lambda kv: kv[1])
    return best_k if best_v > 10.0 else None


def load_prev_json(filename: str) -> dict | None:
    p = PREV_DIR / filename
    if not p.exists():
        return None
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return None


def compute_mix_metrics(gen_mw: dict[str, float]) -> dict:
    total = sum(max(0.0, v) for v in gen_mw.values())
    if total <= 0.1:
        return {}
    ren = sum(
        max(0.0, gen_mw.get(k, 0.0))
        for k in ("solar", "wind_onshore", "wind_offshore", "hydro", "biomass", "geothermal", "other_ren")
    )
    cf = ren + max(0.0, gen_mw.get("nuclear", 0.0))
    co2_life = sum(max(0.0, v) * LIFECYCLE_CO2.get(k, 400.0) for k, v in gen_mw.items()) / total
    co2_direct = sum(max(0.0, v) * DIRECT_CO2.get(k, 350.0) for k, v in gen_mw.items()) / total
    out = {
        "co2_lifecycle": round(co2_life, 1),
        "co2_direct": round(co2_direct, 1),
        "ren_pct": round((ren / total) * 100.0, 1),
        "carbon_free_pct": round((cf / total) * 100.0, 1),
    }
    dom = dominant_source_from_mix(gen_mw)
    if dom:
        out["dominant_source"] = dom
    return out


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
                    has_in = any(ch.tag.endswith("inBiddingZone_Domain.mRID") for ch in ts)
                    has_out = any(ch.tag.endswith("outBiddingZone_Domain.mRID") for ch in ts)
                    if has_out and not has_in:
                        continue  # skip consumption-only series (e.g. pumped storage load)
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


UK_REGION_NAMES_DE = {
    "North Scotland": "Nordschottland",
    "South Scotland": "Südschottland",
    "North West England": "Nordwestengland",
    "North East England": "Nordostengland",
    "Yorkshire": "Yorkshire",
    "North Wales & Merseyside": "Nordwales & Merseyside",
    "South Wales": "Südwales",
    "West Midlands": "West Midlands",
    "East Midlands": "East Midlands",
    "East England": "Ostengland",
    "South West England": "Südwestengland",
    "South England": "Südengland",
    "London": "London",
    "South East England": "Südostengland",
    "England": "England",
    "Scotland": "Schottland",
    "Wales": "Wales",
    "GB": "Großbritannien Gesamt",
}


def _uk_mix_to_slot(ts_sec: int, by_fuel: dict[str, float]) -> dict:
    sol = round(max(0.0, by_fuel.get("solar", 0.0)), 1)
    won = round(max(0.0, by_fuel.get("wind", 0.0)), 1)
    hyd = round(max(0.0, by_fuel.get("hydro", 0.0)), 1)
    bio = round(max(0.0, by_fuel.get("biomass", 0.0)), 1)
    nuc = round(max(0.0, by_fuel.get("nuclear", 0.0)), 1)
    gas = round(max(0.0, by_fuel.get("gas", 0.0)), 1)
    hc = round(max(0.0, by_fuel.get("coal", 0.0)), 1)
    oth = round(max(0.0, by_fuel.get("other", 0.0) + by_fuel.get("imports", 0.0)), 1)
    ren_pct = round(min(100.0, sol + won + hyd + bio), 1)
    return {
        "ts": ts_sec,
        "sol": sol,
        "won": won,
        "hyd": hyd,
        "bio": bio,
        "nuc": nuc,
        "gas": gas,
        "hc": hc,
        "oth": oth,
        "ren": ren_pct,
    }


def fetch_uk_neso(now_utc: datetime, prev_uk_detail: dict | None = None) -> tuple[list[dict], dict | None, dict]:
    """Fetches UK NESO live CO2 + 24h percentage Origin-Chart + all 18 UK regions (OGL v3.0)."""
    code, body = http_get("https://api.carbonintensity.org.uk/intensity")
    if code != 200 or not body:
        return [], prev_uk_detail, {"source_id": "uk_neso", "status": "ERROR", "zones_updated": 0, "message": f"HTTP {code}"}
    try:
        data = json.loads(body)["data"][0]["intensity"]
        co2 = data.get("actual") or data.get("forecast")
        gen_code, gen_body = http_get("https://api.carbonintensity.org.uk/generation")
        ren_pct = None
        cf_pct = None
        dom_uk = None
        if gen_code == 200 and gen_body:
            mix = json.loads(gen_body)["data"]["generationmix"]
            by_fuel = {m["fuel"]: float(m["perc"]) for m in mix}
            ren_pct = round(by_fuel.get("wind", 0) + by_fuel.get("solar", 0) + by_fuel.get("hydro", 0) + by_fuel.get("biomass", 0), 1)
            cf_pct = round(ren_pct + by_fuel.get("nuclear", 0), 1)
            dom_uk = max(
                {
                    "wind": by_fuel.get("wind", 0.0),
                    "solar": by_fuel.get("solar", 0.0),
                    "hydro": by_fuel.get("hydro", 0.0),
                    "biomass": by_fuel.get("biomass", 0.0),
                    "nuclear": by_fuel.get("nuclear", 0.0),
                    "gas": by_fuel.get("gas", 0.0),
                    "coal": by_fuel.get("coal", 0.0),
                }.items(),
                key=lambda kv: kv[1],
            )[0]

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
        if dom_uk:
            zone["dominant_source"] = dom_uk

        # Fetch 24h half-hourly generation mix & 18 UK regions for global_details.json
        uk_regions: list[dict] = []
        from_iso = (now_utc - timedelta(hours=24)).strftime("%Y-%m-%dT%H:%MZ")
        to_iso = now_utc.strftime("%Y-%m-%dT%H:%MZ")
        h_code, h_body = http_get(f"https://api.carbonintensity.org.uk/generation/{from_iso}/{to_iso}", timeout=16)
        hist_slots: list[dict] = []
        if h_code == 200 and h_body:
            for item in json.loads(h_body).get("data", []):
                try:
                    t_str = str(item.get("from", "")).replace("Z", "+00:00")
                    ts_s = int(datetime.fromisoformat(t_str).timestamp())
                    bf = {m["fuel"]: float(m["perc"]) for m in item.get("generationmix", [])}
                    hist_slots.append(_uk_mix_to_slot(ts_s, bf))
                except Exception:
                    pass
        if hist_slots:
            uk_regions.append({
                "id": "UK",
                "name_de": "Großbritannien Gesamt",
                "updated_utc": hist_slots[-1]["ts"],
                "co2_lifecycle": float(co2),
                "co2_direct": round(float(co2) * 0.85, 1),
                "ren_pct": ren_pct if ren_pct is not None else hist_slots[-1]["ren"],
                "carbon_free_pct": cf_pct if cf_pct is not None else round(min(100.0, hist_slots[-1]["ren"] + hist_slots[-1]["nuc"]), 1),
                "generation": hist_slots[-48:],
            })

        reg_code, reg_body = http_get("https://api.carbonintensity.org.uk/regional", timeout=14)
        if reg_code == 200 and reg_body:
            try:
                reg_root = json.loads(reg_body).get("data", [])[0]
                t_str = str(reg_root.get("from", "")).replace("Z", "+00:00")
                reg_ts = int(datetime.fromisoformat(t_str).timestamp()) if t_str else int(now_utc.timestamp())
                for reg in reg_root.get("regions", []):
                    rid_num = reg.get("regionid")
                    sname = str(reg.get("shortname", "")).strip()
                    if not sname or sname.upper() == "GB":
                        continue
                    r_co2 = float((reg.get("intensity") or {}).get("forecast") or co2)
                    bf = {m["fuel"]: float(m["perc"]) for m in reg.get("generationmix", [])}
                    r_slot = _uk_mix_to_slot(reg_ts, bf)
                    r_ren = r_slot["ren"]
                    r_cf = round(min(100.0, r_ren + r_slot["nuc"]), 1)
                    uk_regions.append({
                        "id": f"UK-{rid_num}",
                        "name_de": UK_REGION_NAMES_DE.get(sname, sname),
                        "updated_utc": reg_ts,
                        "co2_lifecycle": round(r_co2, 1),
                        "co2_direct": round(r_co2 * 0.85, 1),
                        "ren_pct": r_ren,
                        "carbon_free_pct": r_cf,
                        "generation": [r_slot],
                    })
            except Exception:
                pass

        # Official 48h CO2 forecast for UK NESO (keyless OGL v3.0)
        uk_co2_fc: list[list] = []
        fc_from = now_utc.strftime("%Y-%m-%dT%H:%MZ")
        fc_code, fc_body = http_get(f"https://api.carbonintensity.org.uk/intensity/{fc_from}/fw48h", timeout=14)
        if fc_code == 200 and fc_body:
            try:
                fc_items = json.loads(fc_body).get("data", [])
                for idx_fc, item in enumerate(fc_items):
                    # Keep hourly cadence (every 2nd 30-min item) to keep global_details compact (~48 pts)
                    if idx_fc % 2 != 0:
                        continue
                    t_str = str(item.get("from", "")).replace("Z", "+00:00")
                    ts_s = int(datetime.fromisoformat(t_str).timestamp())
                    fc_val = (item.get("intensity") or {}).get("forecast")
                    if fc_val is not None:
                        uk_co2_fc.append([ts_s, round(float(fc_val), 1)])
            except Exception:
                pass

        uk_detail = {
            "source": "UK NESO Carbon Intensity (OGL v3.0)",
            "unit_is_percent": True,
            "co2_forecast": uk_co2_fc,
            "regions": uk_regions,
        } if uk_regions else prev_uk_detail

        return [zone], uk_detail, {"source_id": "uk_neso", "status": "OK", "zones_updated": 1, "message": f"UK Live + {max(0, len(uk_regions) - 1)} Regionen OK"}
    except Exception as e:
        return [], prev_uk_detail, {"source_id": "uk_neso", "status": "ERROR", "zones_updated": 0, "message": str(e)}


def fetch_energy_charts_fallback(
    existing_ids: set[str],
    now_utc: datetime,
    prev_snapshot: dict | None,
) -> tuple[list[dict], dict]:
    """
    Fallback for key European zones using real /public_power mixes (including nuclear!)
    instead of /signal heuristics, with graceful fallback to previous snapshot on HTTP 429.
    """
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
    prev_by_id = {z["zone_id"]: z for z in (prev_snapshot or {}).get("zones", []) if isinstance(z, dict) and "zone_id" in z}
    out = []
    start_iso = (now_utc - timedelta(hours=6)).strftime("%Y-%m-%d")
    end_iso = (now_utc + timedelta(days=1)).strftime("%Y-%m-%d")

    for zid, country, name_de, cc in targets:
        if zid in existing_ids:
            continue
        code, body = http_get(f"https://api.energy-charts.info/public_power?country={country}&start={start_iso}&end={end_iso}")
        parsed_zone = None
        if code == 200 and body:
            try:
                gr = json.loads(body)
                gen_mw: dict[str, float] = {}
                for pt in gr.get("production_types", []):
                    nm = str(pt.get("name", "")).lower()
                    vals = [v for v in pt.get("data", []) if v is not None]
                    if not vals:
                        continue
                    v = max(0.0, float(vals[-1]))
                    if "solar" in nm:
                        gen_mw["solar"] = gen_mw.get("solar", 0.0) + v
                    elif "wind offshore" in nm:
                        gen_mw["wind_offshore"] = gen_mw.get("wind_offshore", 0.0) + v
                    elif "wind onshore" in nm or nm == "wind":
                        gen_mw["wind_onshore"] = gen_mw.get("wind_onshore", 0.0) + v
                    elif "hydro" in nm and "pumped storage consumption" not in nm:
                        gen_mw["hydro"] = gen_mw.get("hydro", 0.0) + v
                    elif "biomass" in nm or "geothermal" in nm:
                        gen_mw["biomass"] = gen_mw.get("biomass", 0.0) + v
                    elif "nuclear" in nm:
                        gen_mw["nuclear"] = gen_mw.get("nuclear", 0.0) + v
                    elif "fossil gas" in nm or "natural gas" in nm:
                        gen_mw["gas"] = gen_mw.get("gas", 0.0) + v
                    elif "hard coal" in nm:
                        gen_mw["hard_coal"] = gen_mw.get("hard_coal", 0.0) + v
                    elif "brown coal" in nm or "lignite" in nm:
                        gen_mw["lignite"] = gen_mw.get("lignite", 0.0) + v
                    elif "oil" in nm:
                        gen_mw["oil"] = gen_mw.get("oil", 0.0) + v
                metrics = compute_mix_metrics(gen_mw)
                if metrics:
                    parsed_zone = {
                        "zone_id": zid,
                        "name_de": name_de,
                        "country_code": cc,
                        "region": "EUROPE",
                        "data_tier": "LIVE",
                        "updated_utc": int(now_utc.timestamp()),
                        **metrics,
                        "source": "Energy-Charts Mix (CC BY 4.0)",
                    }
            except Exception:
                pass
        if parsed_zone:
            out.append(parsed_zone)
        elif zid in prev_by_id:
            # Reuse last known snapshot cleanly instead of emitting null/error on HTTP 429
            out.append(prev_by_id[zid])
        time.sleep(2.2)

    return out, {"source_id": "energy_charts", "status": "OK" if out else "IDLE", "zones_updated": len(out), "message": "Fallback aktiv" if out else "Nicht benötigt (ENTSO-E aktiv)"}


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

    start_param = (now_utc - timedelta(hours=24)).strftime("%Y-%m-%dT%H")

    # 1. Split US-EIA into US48 (tiny & ultra-fast) + 2 compact batches of 6-7 regions to avoid HTTP 504 gateway timeouts!
    def _fetch_eia_batch(endpoint: str, rids: list[str], extra_facets: str, length: int, timeout_s: int) -> tuple[int, list[dict]]:
        facets = "".join(f"&facets[respondent][]={rid}" for rid in rids)
        url = (
            f"https://api.eia.gov/v2/electricity/rto/{endpoint}/data/"
            f"?api_key={urllib.parse.quote(api_key)}"
            f"&frequency=hourly&data[0]=value&start={urllib.parse.quote(start_param)}"
            f"{extra_facets}{facets}&sort[0][column]=period&sort[0][direction]=desc&length={length}"
        )
        c, b = http_get(url, timeout=timeout_s)
        if c != 200 or not b:
            time.sleep(1.5)
            c, b = http_get(url, timeout=timeout_s)
        if c == 200 and b:
            try:
                return c, json.loads(b).get("response", {}).get("data", [])
            except Exception:
                return c, []
        return c, []

    batches = [
        ["US48"],
        [r for r, _ in US_EIA_REGIONS[1:7]],
        [r for r, _ in US_EIA_REGIONS[7:]],
    ]
    rows: list[dict] = []
    last_err_code = 0
    for b_idx, b_rids in enumerate(batches):
        if not b_rids:
            continue
        bc, b_rows = _fetch_eia_batch("fuel-type-data", b_rids, "", 450 if b_idx == 0 else 1800, 25 if b_idx == 0 else 32)
        if b_rows:
            rows.extend(b_rows)
        elif bc != 200:
            last_err_code = bc
        time.sleep(0.3)

    if not rows:
        return [], None, {"source_id": "us_eia", "status": "ERROR", "zones_updated": 0, "message": f"HTTP {last_err_code or -1}"}

    # 2. Regional demand (D), 24h demand forecast (DF) & total interchange (TI)
    demand_by_region_ts: dict[str, dict[int, float]] = {}
    forecast_by_region: dict[str, list[list]] = {}
    interchange_by_region_ts: dict[str, dict[int, float]] = {}
    dem_rows: list[dict] = []
    for b_idx, b_rids in enumerate(batches):
        if not b_rids:
            continue
        _, dr = _fetch_eia_batch(
            "region-data",
            b_rids,
            "&facets[type][]=D&facets[type][]=DF&facets[type][]=TI",
            300 if b_idx == 0 else 1300,
            22 if b_idx == 0 else 28,
        )
        dem_rows.extend(dr)
        time.sleep(0.25)

    try:
        now_s = int(now_utc.timestamp())
        tmp_fc: dict[str, dict[int, float]] = {}
        for r in dem_rows:
            rid = str(r.get("respondent", "")).upper()
            tp = str(r.get("type", "")).upper()
            ts = _parse_eia_period_utc(str(r.get("period", "")))
            val = float(r.get("value") or 0.0)
            if not rid or not ts:
                continue
            if tp == "D" and val > 0:
                demand_by_region_ts.setdefault(rid, {})[ts] = val
            elif tp == "TI":
                interchange_by_region_ts.setdefault(rid, {})[ts] = val
            elif tp == "DF" and ts >= now_s - 3600 and val > 0:
                tmp_fc.setdefault(rid, {})[ts] = round(val, 1)
        for rid, fdict in tmp_fc.items():
            forecast_by_region[rid] = [[t, fdict[t]] for t in sorted(fdict.keys())[:24]]
    except Exception:
        pass

    try:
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
            "BAT": "battery",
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
            if k == "battery":
                slot[k] = slot.get(k, 0.0) + val  # signed: + discharge, - charging
            else:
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
                bat = g.get("battery", 0.0)
                oth = g.get("other", 0.0)
                tot_gen = sol + won + hyd + nuc + gas + hc + oil + oth + max(0.0, bat)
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
                    "bat": round(bat, 1),
                    "oth": round(oth, 1),
                    "load": round(load_mw, 1),
                    "res": round(res_mw, 1),
                    "ren": ren_pct,
                })
                latest_gen_dict = {kk: vv for kk, vv in g.items() if kk != "battery"}

            if not gen_list:
                continue
            metrics = compute_mix_metrics(latest_gen_dict)
            if not metrics:
                continue

            ti_map = interchange_by_region_ts.get(rid, {})
            latest_ti = ti_map.get(sorted_ts[-1]) if ti_map else None
            if latest_ti is None and ti_map:
                latest_ti = ti_map[max(ti_map.keys())]

            regions_out.append({
                "id": rid,
                "name_de": name_de,
                "updated_utc": sorted_ts[-1],
                "net_interchange_mw": round(latest_ti, 1) if latest_ti is not None else None,
                "demand_forecast_24h": forecast_by_region.get(rid, []),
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


def _fetch_smard_series(filter_id: int, resolution: str = "quarterhour", chunks: int = 2) -> list[tuple[int, float]]:
    """
    Fetches time series from Bundesnetzagentur SMARD API (DL-DE-BY-2.0, keyless).
    Returns sorted list of (ts_sec, value).
    Note: for quarterhour generation/load series, SMARD values are MWh/15min (multiply by 4.0 -> MW);
    filter 4169 prices are directly in EUR/MWh.
    """
    idx_code, idx_body = http_get(f"https://www.smard.de/app/chart_data/{filter_id}/DE/index_{resolution}.json", timeout=12)
    if idx_code != 200 or not idx_body:
        return []
    try:
        timestamps = json.loads(idx_body).get("timestamps", [])
    except Exception:
        return []
    if not timestamps:
        return []
    by_ts: dict[int, float] = {}
    for ch_ts in timestamps[-chunks:]:
        d_code, d_body = http_get(f"https://www.smard.de/app/chart_data/{filter_id}/DE/{filter_id}_DE_{resolution}_{ch_ts}.json", timeout=12)
        if d_code != 200 or not d_body:
            continue
        try:
            for row in json.loads(d_body).get("series", []):
                if isinstance(row, (list, tuple)) and len(row) >= 2 and row[1] is not None:
                    by_ts[int(row[0] // 1000)] = float(row[1])
        except Exception:
            continue
    return sorted(by_ts.items())


def fetch_de_lu_detail(now_utc: datetime, prev_de_detail: dict | None = None) -> tuple[dict | None, dict]:
    """
    Aggregates DE-LU 15-min prices (yesterday..tomorrow), 48h generation mix,
    cross-border flows, installed power, and 5-day DE weather forecast into a single
    ~35 KB JSON so mobile clients only need 1 GitHub request instead of 5 direct API calls.
    Falls back automatically to SMARD (Bundesnetzagentur, DL-DE-BY-2.0) + aWATTar when
    Energy-Charts returns HTTP 503/5xx.
    """
    start_iso = (now_utc - timedelta(days=1)).strftime("%Y-%m-%d")
    end_price_iso = (now_utc + timedelta(days=2)).strftime("%Y-%m-%d")
    end_gen_iso = (now_utc + timedelta(days=1)).strftime("%Y-%m-%d")

    prices_out: list[dict] = []
    gen_out: list[dict] = []
    flows_out: list[dict] = []
    installed_out: list[dict] = []
    weather_out: list[dict] = []
    price_src = "Energy-Charts"
    gen_src = "Energy-Charts"

    # 1. DE-LU Prices (Energy-Charts -> SMARD 4169 15-min fallback -> aWATTar fallback)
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
        start_ts = int((now_utc - timedelta(days=1)).timestamp()) - 3600
        end_price_ts = int((now_utc + timedelta(days=2)).timestamp())
        sm_prices = _fetch_smard_series(4169, resolution="quarterhour", chunks=2)
        if sm_prices:
            for ts_s, val in sm_prices:
                if start_ts <= ts_s <= end_price_ts:
                    prices_out.append({"ts": ts_s, "spot": round(val, 2), "min": 15})
            if prices_out:
                price_src = "SMARD"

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
                if prices_out:
                    price_src = "aWATTar"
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

    if not gen_out:
        # SMARD 15-min generation/load fallback (values are MWh/15min -> multiply by 4.0 to convert to MW!)
        smard_filters = {
            4068: "so",
            1225: "wf",
            4067: "wo",
            1226: "hy",
            4066: "bi",
            4069: "hc",
            1223: "li",
            4071: "ga",
            4070: "st",
            410: "lo",
            4359: "rl",
        }
        sm_by_ts: dict[int, dict[str, float]] = {}
        try:
            with ThreadPoolExecutor(max_workers=6) as sm_pool:
                futs = {fid: sm_pool.submit(_fetch_smard_series, fid, "quarterhour", 2) for fid in smard_filters}
                for fid, fut in futs.items():
                    key = smard_filters[fid]
                    for ts_s, val_mwh_15m in fut.result():
                        sm_by_ts.setdefault(ts_s, {})[key] = max(0.0, val_mwh_15m * 4.0)
        except Exception:
            sm_by_ts = {}

        if sm_by_ts:
            cutoff_48h = int(now_utc.timestamp()) - 48 * 3600
            valid_ts = sorted(t for t, d in sm_by_ts.items() if t >= cutoff_48h and d.get("lo", 0.0) > 1000.0)
            if valid_ts:
                latest_ts = valid_ts[-1]
                recent_12h_cut = latest_ts - 12 * 3600
                for ts_s in valid_ts:
                    if ts_s < recent_12h_cut and (ts_s % 3600 != 0):
                        continue
                    d = sm_by_ts[ts_s]
                    lo_v = round(d.get("lo", 0.0), 1)
                    so_v = round(d.get("so", 0.0), 1)
                    wo_v = round(d.get("wo", 0.0), 1)
                    wf_v = round(d.get("wf", 0.0), 1)
                    hy_v = round(d.get("hy", 0.0), 1)
                    bi_v = round(d.get("bi", 0.0), 1)
                    rl_v = round(d.get("rl", max(0.0, lo_v - so_v - wo_v - wf_v)), 1)
                    ren_sum = so_v + wo_v + wf_v + hy_v + bi_v
                    rs_v = round(min(100.0, 100.0 * ren_sum / lo_v), 1) if lo_v > 0.0 else None
                    gen_out.append({
                        "ts": ts_s,
                        "so": so_v,
                        "wo": wo_v,
                        "wf": wf_v,
                        "hy": hy_v,
                        "bi": bi_v,
                        "nu": 0.0,
                        "ga": round(d.get("ga", 0.0), 1),
                        "hc": round(d.get("hc", 0.0), 1),
                        "li": round(d.get("li", 0.0), 1),
                        "oi": 0.0,
                        "st": round(d.get("st", 0.0), 1),
                        "im": 0.0,
                        "lo": lo_v,
                        "rl": rl_v,
                        "rs": rs_v,
                    })
                if gen_out:
                    gen_src = "SMARD"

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

    # 6. DE 48h Renewable Share Forecast (for CO2 future trajectory)
    ren_fc_out: list[list] = []
    rf_code, rf_body = http_get("https://api.energy-charts.info/ren_share_forecast?country=de", timeout=14)
    if rf_code == 200 and rf_body:
        try:
            rfj = json.loads(rf_body)
            now_s = int(now_utc.timestamp()) - 7200
            last_kept_ts = 0
            for ts_v, val_v in zip(rfj.get("unix_seconds", []), rfj.get("ren_share", [])):
                if val_v is None:
                    continue
                t_i = int(ts_v)
                if t_i >= now_s and (t_i - last_kept_ts >= 3500 or last_kept_ts == 0):
                    ren_fc_out.append([t_i, round(float(val_v), 1)])
                    last_kept_ts = t_i
        except Exception:
            pass

    if not flows_out and isinstance(prev_de_detail, dict) and prev_de_detail.get("flows"):
        flows_out = prev_de_detail["flows"]
    if not installed_out and isinstance(prev_de_detail, dict) and prev_de_detail.get("installed"):
        installed_out = prev_de_detail["installed"]
    if not ren_fc_out and isinstance(prev_de_detail, dict) and prev_de_detail.get("ren_forecast"):
        ren_fc_out = prev_de_detail["ren_forecast"]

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
        "ren_forecast": ren_fc_out[:60],
    }
    return detail, {
        "source_id": "de_lu_detail",
        "status": "OK",
        "zones_updated": 1,
        "message": f"{len(prices_out)} Preise ({price_src}), {len(gen_out)} Mix-Slots ({gen_src})",
    }


PRICE_CACHE_BIDS = [
    "DE-LU", "FR", "AT", "CH", "NL", "BE", "ES", "PT", "IT-North", "IT-South", "PL",
    "CZ", "DK1", "DK2", "NO1", "NO2", "NO3", "NO4", "NO5", "SE1", "SE2", "SE3", "SE4",
    "FI", "GR", "RO", "BG", "RS", "HU", "SK", "HR", "SI", "EE", "LV", "LT",
]


def fetch_uk_elexon_prices(now_utc: datetime, fx_eur: dict) -> tuple[list[list], list[list]]:
    """
    Fetches keyless UK 30-min wholesale market index prices (GBP/MWh) from Elexon BMRS Insights API
    (BSC Open Data Licence) and converts them to EUR/MWh using ECB FX rate.
    Returns (gbp_slots, eur_slots) where each entry is [ts_sec, value].
    """
    from_str = (now_utc - timedelta(hours=24)).strftime("%Y-%m-%dT%H:%MZ")
    to_str = (now_utc + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%MZ")
    url = (
        "https://data.elexon.co.uk/bmrs/api/v1/balancing/pricing/market-index"
        f"?from={urllib.parse.quote(from_str)}&to={urllib.parse.quote(to_str)}&format=json"
    )
    code, body = http_get(url, timeout=16, headers={"Accept": "application/json"})
    if code != 200 or not body:
        return [], []
    try:
        rows = json.loads(body).get("data", [])
        apx_by_ts: dict[int, float] = {}
        any_by_ts: dict[int, list[float]] = {}
        for r in rows:
            if not isinstance(r, dict):
                continue
            price = r.get("price")
            ts_str = str(r.get("startTime", "")).strip()
            if price is None or not ts_str:
                continue
            p_val = float(price)
            vol = float(r.get("volume") or 0.0)
            prov = str(r.get("dataProvider", "")).upper()
            ts_s = int(datetime.fromisoformat(ts_str.replace("Z", "+00:00")).timestamp())
            if prov == "APXMIDP" and (vol > 0.0 or p_val != 0.0):
                apx_by_ts[ts_s] = p_val
            elif vol > 0.0:
                any_by_ts.setdefault(ts_s, []).append(p_val)
        merged: dict[int, float] = {}
        for t in sorted(set(apx_by_ts.keys()) | set(any_by_ts.keys())):
            if t in apx_by_ts:
                merged[t] = apx_by_ts[t]
            elif any_by_ts.get(t):
                vals = any_by_ts[t]
                merged[t] = sum(vals) / len(vals)
        gbp_rate = float((fx_eur.get("rates") or {}).get("GBP") or 0.84)
        if gbp_rate <= 0.1:
            gbp_rate = 0.84
        sorted_ts = sorted(merged.keys())[-48:]
        gbp_slots = [[t, round(merged[t], 2)] for t in sorted_ts]
        eur_slots = [[t, round(merged[t] / gbp_rate, 2)] for t in sorted_ts]
        return gbp_slots, eur_slots
    except Exception:
        return [], []


def fetch_ireland_semopx_prices() -> list[list]:
    """
    Fetches keyless Ireland (ROI-DA) Day-Ahead EUR/MWh prices from public SEMOpx static reports API.
    Returns list of [ts_sec, eur_mwh].
    """
    list_url = (
        "https://reports.semopx.com/api/v1/documents/static-reports"
        "?DPuG_ID=EA-001&ReportName=Market%20Results&sort_by=PublishTime&order_by=DESC&page_size=12"
    )
    code, body = http_get(list_url, timeout=16, headers={"Accept": "application/json"})
    if code != 200 or not body:
        return []
    try:
        items = json.loads(body).get("items", [])
        dam_item = next(
            (it for it in items if str(it.get("ResourceName", "")).startswith("MarketResult_SEM-DA_")),
            None,
        )
        if not dam_item:
            return []
        res_name = str(dam_item["ResourceName"])
        c2, csv_body = http_get(f"https://reports.semopx.com/documents/{urllib.parse.quote(res_name)}", timeout=18)
        if c2 != 200 or not csv_body:
            return []
        lines = csv_body.splitlines()
        in_target = False
        for market_tag in ("Market;ROI-DA", "Market;NI-DA"):
            in_target = False
            for idx, ln in enumerate(lines):
                s = ln.strip()
                if s.startswith("Market;"):
                    in_target = (s == market_tag)
                elif in_target and s.startswith("Index prices;") and s.endswith(";EUR"):
                    if idx + 2 < len(lines):
                        ts_parts = [p.strip() for p in lines[idx + 1].split(";") if p.strip()]
                        val_parts = [p.strip().replace(",", ".") for p in lines[idx + 2].split(";") if p.strip()]
                        slots: list[list] = []
                        for t_str, v_str in zip(ts_parts, val_parts):
                            try:
                                ts_s = int(datetime.fromisoformat(t_str.replace("Z", "+00:00")).timestamp())
                                slots.append([ts_s, round(float(v_str), 2)])
                            except Exception:
                                pass
                        if slots:
                            return slots
        return []
    except Exception:
        return []


def update_eu_prices_cache(
    now_utc: datetime,
    de_prices: list[dict],
    prev_cache: dict | None,
    fx_eur: dict | None = None,
) -> tuple[dict, dict]:
    """
    Maintains 1x-daily cached EU day-ahead spot prices (CC BY 4.0 from Energy-Charts)
    plus UK (Elexon BMRS Open Data) and Ireland (SEMOpx Day-Ahead) so the Europe map & ranking
    cover ~37 zones without calling ENTSO-E A44 or hitting HTTP 429.
    Caps Energy-Charts fresh fetches at 8 zones per run.
    """
    cache_zones: dict = dict((prev_cache or {}).get("zones", {}))
    today_date = now_utc.strftime("%Y-%m-%d")
    tomorrow_date = (now_utc + timedelta(days=1)).strftime("%Y-%m-%d")
    today_start_ts = int(datetime.strptime(today_date, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())
    tomorrow_start_ts = today_start_ts + 86400

    # Reuse DE-LU prices already fetched for de_lu_detail.json
    if de_prices:
        cache_zones["DE-LU"] = {
            "date": today_date,
            "has_tomorrow": any(p["ts"] >= tomorrow_start_ts for p in de_prices),
            "slots": [[p["ts"], p["spot"]] for p in de_prices[-192:]],
        }

    # UK live market index prices (Elexon BMRS, converted GBP -> EUR)
    if fx_eur is not None:
        _, uk_eur = fetch_uk_elexon_prices(now_utc, fx_eur)
        if uk_eur:
            cache_zones["UK"] = {
                "date": today_date,
                "has_tomorrow": any(s[0] >= tomorrow_start_ts for s in uk_eur),
                "slots": uk_eur,
            }

    # Ireland Day-Ahead EUR/MWh prices via SEMOpx open static reports
    ie_existing = cache_zones.get("IE")
    ie_has_today = isinstance(ie_existing, dict) and any(today_start_ts <= s[0] < tomorrow_start_ts for s in ie_existing.get("slots", []))
    ie_has_tomorrow = isinstance(ie_existing, dict) and any(s[0] >= tomorrow_start_ts for s in ie_existing.get("slots", []))
    if not ie_has_today or (now_utc.hour >= 13 and not ie_has_tomorrow):
        ie_slots = fetch_ireland_semopx_prices()
        if ie_slots:
            cache_zones["IE"] = {
                "date": today_date,
                "has_tomorrow": any(s[0] >= tomorrow_start_ts for s in ie_slots),
                "slots": ie_slots,
            }

    fetches = 0
    for bzn in PRICE_CACHE_BIDS:
        if bzn == "DE-LU":
            continue
        existing = cache_zones.get(bzn)
        has_today = isinstance(existing, dict) and any(today_start_ts <= s[0] < tomorrow_start_ts for s in existing.get("slots", []))
        has_tomorrow = isinstance(existing, dict) and any(s[0] >= tomorrow_start_ts for s in existing.get("slots", []))
        need_tomorrow = (now_utc.hour >= 12) and not has_tomorrow
        if has_today and not need_tomorrow:
            continue
        if fetches >= 8:
            continue
        fetches += 1
        code, body = http_get(f"https://api.energy-charts.info/price?bzn={urllib.parse.quote(bzn)}&start={today_date}&end={tomorrow_date}")
        if code == 200 and body:
            try:
                pr = json.loads(body)
                ts_arr = pr.get("unix_seconds", [])
                val_arr = pr.get("price", [])
                slots = [[int(t), round(float(v), 2)] for t, v in zip(ts_arr, val_arr) if v is not None]
                if slots:
                    cache_zones[bzn] = {
                        "date": today_date,
                        "has_tomorrow": any(s[0] >= tomorrow_start_ts for s in slots),
                        "slots": slots,
                    }
            except Exception:
                pass
        elif code in (429, 502, 503, 504):
            break
        time.sleep(2.3)

    return {
        "updated_utc": int(now_utc.timestamp()),
        "zones": cache_zones,
    }, {
        "source_id": "eu_spot_prices",
        "status": "OK",
        "zones_updated": len(cache_zones),
        "message": f"{len(cache_zones)} EU-Preiszonen im Tages-Cache ({fetches} neu)",
    }


def lookup_current_spot(price_cache: dict, zone_id: str, now_ts: int) -> float | None:
    entry = price_cache.get("zones", {}).get(zone_id)
    if not isinstance(entry, dict):
        return None
    best_spot = None
    best_dt = 10**9
    for pair in entry.get("slots", []):
        if len(pair) < 2:
            continue
        dt = abs(now_ts - int(pair[0]))
        if dt < best_dt and dt <= 5400:
            best_dt = dt
            best_spot = float(pair[1])
    return best_spot


def extract_non_eu_eur_spot(detail_obj: dict | None, fx_eur: dict, now_ts: int) -> float | None:
    if not isinstance(detail_obj, dict):
        return None
    fallback_rates = {"AUD": 1.65, "CAD": 1.48, "NZD": 1.80, "GBP": 0.84, "EUR": 1.0}
    rates = fx_eur.get("rates") if isinstance(fx_eur, dict) else {}
    for reg in detail_obj.get("regions", []):
        if not isinstance(reg, dict):
            continue
        slots = reg.get("price_slots") or []
        curr = str(reg.get("price_currency") or "").upper()
        if not slots or not curr:
            continue
        chosen = None
        for pair in slots:
            if isinstance(pair, (list, tuple)) and len(pair) >= 2:
                try:
                    t_s = int(pair[0])
                    v = float(pair[1])
                except Exception:
                    continue
                if t_s <= now_ts + 1800:
                    chosen = v
        if chosen is None:
            try:
                chosen = float(slots[-1][1])
            except Exception:
                chosen = None
        if chosen is None:
            continue
        rate = float((rates or {}).get(curr) or fallback_rates.get(curr) or 0.0)
        if rate > 0.0:
            return round(chosen / rate, 2)
    return None


TRADE_PARTNER_NORM = {
    "france": "FR", "fr": "FR",
    "austria": "AT", "at": "AT",
    "switzerland": "CH", "ch": "CH",
    "netherlands": "NL", "nl": "NL",
    "belgium": "BE", "be": "BE",
    "poland": "PL", "pl": "PL",
    "czech republic": "CZ", "czechia": "CZ", "cz": "CZ",
    "denmark": "DK1", "denmark 1": "DK1", "denmark 2": "DK2", "dk1": "DK1", "dk2": "DK2", "dk": "DK1",
    "norway": "NO2", "norway 2": "NO2", "no2": "NO2", "no": "NO2",
    "sweden": "SE4", "sweden 4": "SE4", "se4": "SE4", "se": "SE4",
    "luxembourg": "LU", "lu": "LU",
    "united kingdom": "UK", "great britain": "UK", "uk": "UK", "gb": "UK",
}


def _aggregate_energy_charts_trade(endpoint: str, start_iso: str, end_iso: str) -> list[dict] | None:
    code, body = http_get(f"https://api.energy-charts.info/{endpoint}?country=de&start={start_iso}&end={end_iso}", timeout=26)
    if code != 200 or not body:
        return None
    try:
        root = json.loads(body)
        ts_arr = root.get("unix_seconds", [])
        if len(ts_arr) < 2:
            return None
        # Compute dt_hours per interval (15m = 0.25h, 60m = 1.0h)
        dts = []
        for i in range(len(ts_arr)):
            dt_sec = (ts_arr[i + 1] - ts_arr[i]) if i + 1 < len(ts_arr) else (ts_arr[i] - ts_arr[i - 1])
            dts.append(max(0.25, min(1.0, dt_sec / 3600.0)))

        totals: dict[str, list[float]] = {}
        for c in root.get("countries", []):
            raw_name = str(c.get("name", "")).strip()
            if not raw_name or raw_name.lower() == "sum":
                continue
            vals = c.get("data", [])
            non_null = [abs(float(v)) for v in vals if v is not None]
            if not non_null:
                continue
            # Energy-Charts returns GW (magnitude < 60); normalize to GW -> GWh when integrating
            to_gw = 1.0 if max(non_null) < 60.0 else 0.001
            partner = TRADE_PARTNER_NORM.get(raw_name.lower(), raw_name.upper()[:6])
            imp_gwh = 0.0
            exp_gwh = 0.0
            for i in range(min(len(ts_arr), len(vals))):
                v = vals[i]
                if v is None:
                    continue
                gw = float(v) * to_gw
                gwh = abs(gw) * dts[i]
                if gw >= 0:
                    imp_gwh += gwh
                else:
                    exp_gwh += gwh
            entry = totals.setdefault(partner, [0.0, 0.0])
            entry[0] += imp_gwh
            entry[1] += exp_gwh

        return [
            {"p": p, "imp": round(v[0], 1), "exp": round(v[1], 1)}
            for p, v in sorted(totals.items(), key=lambda kv: kv[1][0] + kv[1][1], reverse=True)
            if (v[0] + v[1]) > 0.5
        ]
    except Exception:
        return None


def update_trade_balance_de(now_utc: datetime, prev_trade: dict | None) -> tuple[dict, dict]:
    """
    Precomputes DE Import/Export balances (Physical cbpf + Commercial cbet) for 2023..2026
    and monthly breakdowns for the current year. Completed years stay cached forever!
    Caps fresh calls per run at 4 so it bootstraps safely without hitting HTTP 429.
    """
    cache = prev_trade if isinstance(prev_trade, dict) else {}
    periods: dict = dict(cache.get("periods", {}))
    # Normalize any legacy cached "DE-LU" partner key to physical neighbor "LU" (Luxemburg)
    for entry in periods.values():
        if isinstance(entry, dict) and isinstance(entry.get("partners"), list):
            for partner in entry["partners"]:
                if isinstance(partner, dict) and partner.get("p") == "DE-LU":
                    partner["p"] = "LU"
    cur_year = now_utc.year
    cur_month_key = now_utc.strftime("%Y-%m")
    today_iso = now_utc.strftime("%Y-%m-%d")

    targets: list[tuple[str, str, str, bool]] = []
    # Years (completed years cached permanently once present)
    for yr in range(2023, cur_year + 1):
        s_iso = f"{yr}-01-01"
        e_iso = today_iso if yr == cur_year else f"{yr}-12-31"
        targets.append((str(yr), s_iso, e_iso, yr == cur_year))
    # Current year months up to current month
    for m in range(1, now_utc.month + 1):
        m_key = f"{cur_year}-{m:02d}"
        s_iso = f"{m_key}-01"
        if m == now_utc.month:
            e_iso = today_iso
        else:
            next_m = datetime(cur_year + (m // 12), (m % 12) + 1, 1, tzinfo=timezone.utc) - timedelta(days=1)
            e_iso = next_m.strftime("%Y-%m-%d")
        targets.append((m_key, s_iso, e_iso, m_key == cur_month_key))

    now_ts = int(now_utc.timestamp())
    calls = 0
    for p_key, s_iso, e_iso, is_mutable in targets:
        for mode_key, endpoint in (("PHYSICAL", "cbpf"), ("COMMERCIAL", "cbet")):
            full_key = f"{mode_key}_{p_key}"
            existing = periods.get(full_key)
            if isinstance(existing, dict) and existing.get("partners"):
                if not is_mutable:
                    continue
                if now_ts - int(existing.get("updated_utc", 0)) < 21600:  # 6h TTL for live month/year
                    continue
            if calls >= 4:
                continue
            calls += 1
            res = _aggregate_energy_charts_trade(endpoint, s_iso, e_iso)
            if res:
                periods[full_key] = {
                    "updated_utc": now_ts,
                    "partners": res,
                }
            elif ec_is_down():
                break
            time.sleep(2.4)
        if ec_is_down():
            break

    out = {
        "generated_at_utc": now_ts,
        "zone": "DE-LU",
        "periods": periods,
    }
    return out, {
        "source_id": "trade_balance_de",
        "status": "OK",
        "zones_updated": len(periods),
        "message": f"{len(periods)} DE-Bilanzen bereit ({calls} neu)",
    }


def compute_germany_gsi_map(now_utc: datetime, prev_gsi: dict | None) -> tuple[dict | None, dict]:
    """
    Computes 48-hour hourly Green Power Index (0..100) for all 434 German districts
    from 1 compact Open-Meteo batch request (42 Germany points), Energy-Charts 48h
    ren_share_forecast, and live SMARD German TSO control area shares.
    """
    meta_path = Path("districts_meta.json")
    if not meta_path.exists():
        return prev_gsi, {"source_id": "germany_gsi", "status": "SKIPPED", "zones_updated": 0, "message": "districts_meta.json fehlt"}

    districts = json.loads(meta_path.read_text(encoding="utf-8")).get("districts", [])
    # 1. Single Open-Meteo grid request over Germany (42 pts)
    lats = [47.6, 48.8, 50.0, 51.2, 52.4, 53.6, 54.8]
    lons = [6.2, 7.9, 9.6, 11.3, 13.0, 14.6]
    coords = [(la, lo) for la in lats for lo in lons]
    lat_str = ",".join(str(c[0]) for c in coords)
    lon_str = ",".join(str(c[1]) for c in coords)
    om_url = (
        f"https://api.open-meteo.com/v1/forecast?latitude={lat_str}&longitude={lon_str}"
        "&hourly=wind_speed_100m,shortwave_radiation&wind_speed_unit=ms&timezone=UTC&forecast_days=3"
    )
    om_code, om_body = http_get(om_url, timeout=24)
    if om_code != 200 or not om_body:
        return prev_gsi, {"source_id": "germany_gsi", "status": "ERROR" if not prev_gsi else "PARTIAL", "zones_updated": 0, "message": f"Open-Meteo HTTP {om_code}"}

    # 2. National 48h ren_share_forecast
    ec_ren_hourly: list[tuple[int, float]] = []
    ec_code, ec_body = http_get("https://api.energy-charts.info/ren_share_forecast?country=de")
    if ec_code == 200 and ec_body:
        try:
            ej = json.loads(ec_body)
            for ts, val in zip(ej.get("unix_seconds", []), ej.get("ren_share", [])):
                if val is not None:
                    ec_ren_hourly.append((int(ts), float(val)))
        except Exception:
            pass

    # 3. Quick SMARD TSO control area baseline boost (latest hour per TSO)
    tso_boost: dict[str, float] = {"50Hertz": 5.0, "TenneT": 3.0, "Amprion": -3.0, "TransnetBW": -2.0}
    try:
        for area in ("50Hertz", "Amprion", "TenneT", "TransnetBW"):
            idx_c, idx_b = http_get(f"https://www.smard.de/app/chart_data/410/{area}/index_hour.json", timeout=8)
            w_c, w_b = http_get(f"https://www.smard.de/app/chart_data/4067/{area}/index_hour.json", timeout=8)
            s_c, s_b = http_get(f"https://www.smard.de/app/chart_data/4068/{area}/index_hour.json", timeout=8)
            if idx_c == 200 and w_c == 200 and s_c == 200:
                t_l = json.loads(idx_b)["timestamps"][-1]
                t_w = json.loads(w_b)["timestamps"][-1]
                t_s = json.loads(s_b)["timestamps"][-1]
                _, dl = http_get(f"https://www.smard.de/app/chart_data/410/{area}/410_{area}_hour_{t_l}.json", timeout=8)
                _, dw = http_get(f"https://www.smard.de/app/chart_data/4067/{area}/4067_{area}_hour_{t_w}.json", timeout=8)
                _, ds = http_get(f"https://www.smard.de/app/chart_data/4068/{area}/4068_{area}_hour_{t_s}.json", timeout=8)
                lv = [p[1] for p in json.loads(dl)["series"] if p[1] is not None][-1]
                wv = [p[1] for p in json.loads(dw)["series"] if p[1] is not None][-1]
                sv = [p[1] for p in json.loads(ds)["series"] if p[1] is not None][-1]
                if lv > 100:
                    share = ((wv + sv) / lv) * 100.0
                    tso_boost[area] = max(-14.0, min(18.0, (share - 55.0) * 0.25))
    except Exception:
        pass

    try:
        items = json.loads(om_body)
        if isinstance(items, dict):
            items = [items]
        times = items[0].get("hourly", {}).get("time", [])
        cur_hour_str = now_utc.strftime("%Y-%m-%dT%H:00")
        start_idx = 0
        for i, t in enumerate(times):
            if t >= cur_hour_str:
                start_idx = i
                break
        horizon = min(48, len(times) - start_idx)
        if horizon <= 0:
            return prev_gsi, {"source_id": "germany_gsi", "status": "ERROR", "zones_updated": 0, "message": "Keine Stunden"}

        start_ts = int(datetime.fromisoformat(times[start_idx]).replace(tzinfo=timezone.utc).timestamp())

        # Extract [point][hour] arrays for fast interpolation
        wind_grid = [[float(it["hourly"]["wind_speed_100m"][start_idx + h] or 0.0) for h in range(horizon)] for it in items]
        solar_grid = [[float(it["hourly"]["shortwave_radiation"][start_idx + h] or 0.0) for h in range(horizon)] for it in items]

        # Precompute national base % per hour
        nat_base: list[float] = []
        for h in range(horizon):
            h_ts = start_ts + h * 3600
            matched = None
            if ec_ren_hourly:
                matched = min(ec_ren_hourly, key=lambda pair: abs(pair[0] - h_ts))[1]
            nat_base.append(matched if matched is not None else 55.0)

        scores_map: dict[str, list[int]] = {}
        for d in districts:
            lat = float(d["lat"])
            lon = float(d["lon"])
            ww = float(d["ww"])
            sw = float(d["sw"])
            tso = str(d["t"])
            boost = tso_boost.get(tso, 0.0)

            # Inverse-distance interpolation across nearest grid points
            weights = []
            for p_idx, (gla, glo) in enumerate(coords):
                d2 = (gla - lat) ** 2 + ((glo - lon) * 0.65) ** 2
                if d2 < 2.2:
                    weights.append((p_idx, 1.0 / max(0.02, d2)))
            if not weights:
                weights = [(0, 1.0)]
            w_sum = sum(w for _, w in weights)

            arr = []
            for h in range(horizon):
                w_spd = sum(wind_grid[pi][h] * w for pi, w in weights) / w_sum
                s_rad = sum(solar_grid[pi][h] * w for pi, w in weights) / w_sum
                # Wind capacity factor curve (cut-in ~3 m/s, rated ~12 m/s) + Solar PV curve
                wind_cf = min(1.0, max(0.0, (w_spd - 2.2) / 10.5)) ** 1.35
                solar_cf = min(1.0, max(0.0, s_rad / 650.0))
                local_signal = (wind_cf * ww * 44.0) + (solar_cf * sw * 34.0)
                base = nat_base[h] * 0.42 + boost * (0.55 if h < 12 else 0.25)
                score = int(round(max(4.0, min(99.0, base + local_signal))))
                arr.append(score)
            scores_map[d["id"]] = arr

        out = {
            "generated_at_utc": int(now_utc.timestamp()),
            "start_utc": start_ts,
            "source": "SMARD Regelzonen + Energy-Charts + Open-Meteo (GitHub)",
            "scores": scores_map,
        }
        return out, {
            "source_id": "germany_gsi",
            "status": "OK",
            "zones_updated": len(scores_map),
            "message": f"{len(scores_map)} Landkreise × {horizon}h berechnet",
        }
    except Exception as e:
        return prev_gsi, {"source_id": "germany_gsi", "status": "ERROR", "zones_updated": 0, "message": str(e)}


def fetch_de_national_stats(
    now_utc: datetime,
    prev_stats: dict | None,
    charging_plz: dict | None,
) -> dict:
    """
    Daily-cached Germany-wide transition totals from Bundesnetzagentur MaStR (pageSize=1, zero-key),
    Energy-Charts monthly storage capacity (GWh) & renewable yearly averages, plus BNetzA charging totals.
    """
    now_ts = int(now_utc.timestamp())
    cur_year = now_utc.year
    prev_year = cur_year - 1
    out = dict(prev_stats) if isinstance(prev_stats, dict) else {}

    need_refresh = (
        not out.get("solar_count")
        or out.get("battery_capacity_gwh") is None
        or out.get("ren_share_avg_cur_year") is None
        or (now_ts - int(out.get("updated_utc", 0)) >= 64800)
    )
    if need_refresh:
        mastr_base = (
            "https://www.marktstammdatenregister.de/MaStR/Einheit/EinheitJson/"
            "GetErweiterteOeffentlicheEinheitStromerzeugung?page=1&pageSize=1&filter="
        )
        mastr_queries = [
            ("solar_count", "Betriebs-Status~eq~'35'~and~Energietr%C3%A4ger~eq~'2495'"),
            ("solar_new_cur_year", f"Betriebs-Status~eq~'35'~and~Energietr%C3%A4ger~eq~'2495'~and~Inbetriebnahmedatum%20der%20Einheit~gt~'31.12.{prev_year}'"),
            ("balcony_count", "Betriebs-Status~eq~'35'~and~Energietr%C3%A4ger~eq~'2495'~and~Art%20der%20Solaranlage~eq~'2961'"),
            ("balcony_new_cur_year", f"Betriebs-Status~eq~'35'~and~Energietr%C3%A4ger~eq~'2495'~and~Art%20der%20Solaranlage~eq~'2961'~and~Inbetriebnahmedatum%20der%20Einheit~gt~'31.12.{prev_year}'"),
            ("battery_count", "Betriebs-Status~eq~'35'~and~Energietr%C3%A4ger~eq~'2496'"),
            ("battery_new_cur_year", f"Betriebs-Status~eq~'35'~and~Energietr%C3%A4ger~eq~'2496'~and~Inbetriebnahmedatum%20der%20Einheit~gt~'31.12.{prev_year}'"),
            ("wind_count", "Betriebs-Status~eq~'35'~and~Energietr%C3%A4ger~eq~'2497'"),
            ("wind_new_cur_year", f"Betriebs-Status~eq~'35'~and~Energietr%C3%A4ger~eq~'2497'~and~Inbetriebnahmedatum%20der%20Einheit~gt~'31.12.{prev_year}'"),
            ("biomass_count", "Betriebs-Status~eq~'35'~and~Energietr%C3%A4ger~eq~'2493'"),
            ("hydro_count", "Betriebs-Status~eq~'35'~and~Energietr%C3%A4ger~eq~'2498'"),
        ]
        for field, filt in mastr_queries:
            mc, mb = http_get(mastr_base + filt, timeout=16)
            if mc == 200 and mb:
                try:
                    tot = int(json.loads(mb).get("Total") or 0)
                    if tot > 0 or field.endswith("_new_cur_year"):
                        out[field] = tot
                except Exception:
                    pass
            time.sleep(0.15)

        # Monthly installed capacity deltas & battery storage GWh (CC BY 4.0)
        ec_mc, ec_mb = http_get("https://api.energy-charts.info/installed_power?country=de&time_step=monthly", timeout=18)
        if ec_mc == 200 and ec_mb:
            try:
                pts = json.loads(ec_mb).get("production_types", [])
                for pt in pts:
                    nm = str(pt.get("name", "")).lower().strip()
                    vals = [float(v) for v in pt.get("data", []) if v is not None]
                    if not vals:
                        continue
                    cur_v = vals[-1]
                    prev_v = vals[-2] if len(vals) >= 2 else cur_v
                    delta = round(cur_v - prev_v, 2)
                    if "battery" in nm and "capacity" in nm:
                        out["battery_capacity_gwh"] = round(cur_v, 2)
                        out["battery_capacity_month_delta_gwh"] = delta
                    elif nm == "solar dc" or nm == "solar":
                        out["solar_month_delta_gw"] = delta
                    elif nm == "wind onshore":
                        out["wind_on_month_delta_gw"] = delta
                    elif nm == "wind offshore":
                        out["wind_off_month_delta_gw"] = delta
                    elif nm == "biomass":
                        out["biomass_gw"] = round(cur_v, 2)
            except Exception:
                pass
        time.sleep(0.6)

        # Renewable share yearly averages & record day (cur_year & prev_year)
        for yr, avg_key, include_max in (
            (cur_year, "ren_share_avg_cur_year", True),
            (prev_year, "ren_share_avg_prev_year", False),
        ):
            if not include_max and out.get(avg_key) is not None and int(out.get("updated_utc", 0)) > 0:
                continue
            rc, rb = http_get(f"https://api.energy-charts.info/ren_share_daily_avg?country=de&year={yr}", timeout=18)
            if rc == 200 and rb:
                try:
                    rj = json.loads(rb)
                    data = rj.get("data", [])
                    days = rj.get("days", [])
                    pairs = [(i, float(v)) for i, v in enumerate(data) if v is not None]
                    if pairs:
                        out[avg_key] = round(sum(v for _, v in pairs) / len(pairs), 1)
                        if include_max:
                            best_i, best_v = max(pairs, key=lambda x: x[1])
                            out["ren_share_max_day_pct"] = round(best_v, 1)
                            if best_i < len(days):
                                out["ren_share_max_day_date"] = str(days[best_i])
                except Exception:
                    pass
            time.sleep(0.6)
        out["updated_utc"] = now_ts

    # Always aggregate nationwide BNetzA charging infrastructure totals from in-memory charging_plz (0 extra calls!)
    zips_map = (charging_plz or {}).get("zips", {})
    if isinstance(zips_map, dict) and zips_map:
        st_sum = 0
        pt_sum = 0
        ac_sum = 0
        dc_sum = 0
        for row in zips_map.values():
            if isinstance(row, list) and len(row) >= 4:
                st_sum += int(row[0] or 0)
                pt_sum += int(row[1] or 0)
                ac_sum += int(row[2] or 0)
                dc_sum += int(row[3] or 0)
        if pt_sum > 0:
            out["charging_stations_de"] = st_sum
            out["charging_points_de"] = pt_sum
            out["charging_ac_de"] = ac_sum
            out["charging_dc_de"] = dc_sum
    return out


def fetch_de_merit_order_30d(now_utc: datetime) -> list[dict]:
    """Computes 30-day German Merit-Order buckets (Renewable % -> Avg Spot EUR/MWh & negative price hours)."""
    start_iso = (now_utc - timedelta(days=30)).strftime("%Y-%m-%d")
    end_iso = now_utc.strftime("%Y-%m-%d")
    p_code, p_body = http_get(f"https://api.energy-charts.info/price?bzn=DE-LU&start={start_iso}&end={end_iso}", timeout=24)
    if p_code != 200 or not p_body or ec_is_down():
        return []
    time.sleep(2.4)
    g_code, g_body = http_get(f"https://api.energy-charts.info/public_power?country=de&start={start_iso}&end={end_iso}", timeout=24)
    if g_code != 200 or not g_body:
        return []
    try:
        pr = json.loads(p_body)
        price_by_hr: dict[int, list[float]] = {}
        for ts, val in zip(pr.get("unix_seconds", []), pr.get("price", [])):
            if val is None:
                continue
            price_by_hr.setdefault((int(ts) // 3600) * 3600, []).append(float(val))
        price_hr = {h: sum(vs) / len(vs) for h, vs in price_by_hr.items() if vs}

        gr = json.loads(g_body)
        g_ts = gr.get("unix_seconds", [])
        ptypes = gr.get("production_types", [])
        ren_direct: list | None = None
        ren_parts: dict[int, float] = {}
        tot_parts: dict[int, float] = {}
        ren_kw = ("solar", "wind", "hydro", "biomass", "geothermal")
        skip_kw = ("load", "import", "export", "pumped storage consumption", "residual", "renewable share")
        for pt in ptypes:
            nm = str(pt.get("name", "")).lower()
            arr = pt.get("data", [])
            if "renewable share of generation" in nm or ("renewable share" in nm and ren_direct is None):
                ren_direct = arr
                continue
            if any(sk in nm for sk in skip_kw):
                continue
            is_ren = any(rk in nm for rk in ren_kw)
            for idx, v in enumerate(arr):
                if v is None:
                    continue
                fv = float(v)
                if fv <= 0.0:
                    continue
                tot_parts[idx] = tot_parts.get(idx, 0.0) + fv
                if is_ren:
                    ren_parts[idx] = ren_parts.get(idx, 0.0) + fv

        ren_by_hr: dict[int, list[float]] = {}
        for idx, ts in enumerate(g_ts):
            hr = (int(ts) // 3600) * 3600
            rp = None
            if ren_direct is not None and idx < len(ren_direct) and ren_direct[idx] is not None:
                rp = float(ren_direct[idx])
            elif tot_parts.get(idx, 0.0) > 100.0:
                rp = (ren_parts.get(idx, 0.0) / tot_parts[idx]) * 100.0
            if rp is not None:
                ren_by_hr.setdefault(hr, []).append(max(0.0, min(100.0, rp)))

        specs = [
            ("0-20", 0, 20),
            ("20-40", 20, 40),
            ("40-60", 40, 60),
            ("60-80", 60, 80),
            ("80-100", 80, 100),
        ]
        buckets = {s[0]: {"label": s[0], "min": s[1], "max": s[2], "spots": [], "neg": 0} for s in specs}
        for hr, sp in price_hr.items():
            r_list = ren_by_hr.get(hr)
            if not r_list:
                continue
            ren_pct = sum(r_list) / len(r_list)
            for lbl, lo, hi in specs:
                if (lo <= ren_pct < hi) or (hi == 100 and ren_pct >= hi):
                    buckets[lbl]["spots"].append(sp)
                    if sp <= 0.0:
                        buckets[lbl]["neg"] += 1
                    break

        out = []
        for lbl, _, _ in specs:
            b = buckets[lbl]
            cnt = len(b["spots"])
            out.append({
                "label": lbl,
                "min": b["min"],
                "max": b["max"],
                "hours": cnt,
                "avg_spot": round(sum(b["spots"]) / cnt, 2) if cnt else 0.0,
                "neg_hours": b["neg"],
            })
        return out if sum(x["hours"] for x in out) >= 24 else []
    except Exception:
        return []


def fetch_expansion_and_gas(
    now_utc: datetime,
    prev_exp: dict | None,
    gie_api_key: str = "",
    charging_plz: dict | None = None,
) -> tuple[dict | None, dict]:
    """
    Fetches 1x/day German multi-year installed capacity growth (Solar, Wind, Battery) from Energy-Charts
    (CC BY 4.0), GIE AGSI+ & ALSI+ gas/LNG storage metrics, full-year 2025 vs 2026 DE-LU spot records,
    and nationwide MaStR + BNetzA totals.
    """
    now_ts = int(now_utc.timestamp())
    cur_year = now_utc.year
    prev_year = cur_year - 1

    has_inflated_cache = isinstance(prev_exp, dict) and any(
        float(y.get("solar_gw", 0) or 0) > 200.0 for y in prev_exp.get("years", [])
    )
    prev_records = {int(r["year"]): r for r in (prev_exp or {}).get("yearly_records", []) if isinstance(r, dict) and "year" in r}
    has_rich_gas = (
        isinstance((prev_exp or {}).get("gas_storage"), dict)
        and (prev_exp["gas_storage"].get("eu_fill_pct") is not None)
        and (prev_exp["gas_storage"].get("last_year_fill_pct") is not None)
    )
    prev_de_stats = (prev_exp or {}).get("de_stats") if isinstance(prev_exp, dict) else None
    has_buggy_dc = isinstance(prev_de_stats, dict) and int(prev_de_stats.get("charging_dc_de", 0) or 0) > int(prev_de_stats.get("charging_ac_de", 0) or 0)
    has_de_stats = (
        isinstance(prev_de_stats, dict)
        and bool(prev_de_stats.get("solar_count"))
        and (prev_de_stats.get("battery_capacity_gwh") is not None)
        and bool(prev_de_stats.get("charging_points_de"))
        and not has_buggy_dc
    )
    if (
        isinstance(prev_exp, dict)
        and prev_exp.get("years")
        and not has_inflated_cache
        and prev_year in prev_records
        and cur_year in prev_records
        and (has_rich_gas or not gie_api_key)
        and has_de_stats
        and (now_ts - int(prev_exp.get("generated_at_utc", 0)) < 64800)  # 18h TTL
    ):
        if not prev_exp.get("merit_order"):
            mo = fetch_de_merit_order_30d(now_utc)
            if mo:
                prev_exp = {**prev_exp, "merit_order": mo}
        return prev_exp, {
            "source_id": "expansion_and_gas",
            "status": "OK",
            "zones_updated": len(prev_exp.get("years", [])),
            "message": "Ausbau, Gas, DE-Zahlen & Jahresrekorde im 18h-Cache",
        }

    years_out: list[dict] = []
    code, body = http_get("https://api.energy-charts.info/installed_power?country=de&time_step=yearly", timeout=20)
    if code == 200 and body:
        try:
            cr = json.loads(body)
            raw_years = cr.get("time", [])
            pt_list = cr.get("production_types", [])
            buckets_by_year: dict[int, dict[str, float]] = {}
            excluded_terms = ("gross", "plan", "target", "eeg", "ziel", "capacity")
            for idx, y_raw in enumerate(raw_years):
                try:
                    y_int = int(str(y_raw)[:4])
                except Exception:
                    continue
                if y_int < 2010 or y_int > cur_year:
                    continue
                row = {
                    "year": y_int, "solar_gw": 0.0, "wind_on_gw": 0.0, "wind_off_gw": 0.0, "battery_gw": 0.0
                }
                for pt in pt_list:
                    nm = str(pt.get("name", "")).lower().strip()
                    if any(term in nm for term in excluded_terms):
                        continue
                    vals = pt.get("data", [])
                    if idx >= len(vals) or vals[idx] is None:
                        continue
                    v_gw = float(vals[idx])
                    if v_gw <= 0:
                        continue
                    if (nm == "solar" or (nm.startswith("solar") and "battery" not in nm)):
                        row["solar_gw"] = round(max(row["solar_gw"], v_gw), 2)
                    elif nm == "wind offshore" or nm.startswith("wind offshore"):
                        row["wind_off_gw"] = round(max(row["wind_off_gw"], v_gw), 2)
                    elif nm == "wind onshore" or nm == "wind" or nm.startswith("wind onshore"):
                        row["wind_on_gw"] = round(max(row["wind_on_gw"], v_gw), 2)
                    elif ("battery" in nm and "power" in nm) or ("battery" in nm):
                        row["battery_gw"] = round(max(row["battery_gw"], v_gw), 2)
                buckets_by_year[y_int] = row
            years_out = [buckets_by_year[y] for y in sorted(buckets_by_year.keys())]
        except Exception:
            pass

    if not years_out and isinstance(prev_exp, dict):
        years_out = prev_exp.get("years", [])

    # GIE AGSI+ (DE + EU gas storage + YoY + 12m history) & ALSI+ (LNG) with mandatory attribution
    gas_info = (prev_exp or {}).get("gas_storage") if isinstance(prev_exp, dict) else None
    gie_hdr = {"x-key": gie_api_key} if gie_api_key else None
    try:
        g_code, g_body = http_get("https://agsi.gie.eu/api?country=de&size=370", timeout=16, headers=gie_hdr)
        if g_code == 200 and g_body:
            gd = json.loads(g_body).get("data", [])
            if gd and gd[0].get("full") is not None:
                d0 = gd[0]
                last_year_fill = None
                if len(gd) >= 340 and gd[-1].get("full") is not None:
                    last_year_fill = round(float(gd[-1]["full"]), 1)
                else:
                    target_yoy = (now_utc - timedelta(days=364)).strftime("%Y-%m-%d")
                    for row in reversed(gd):
                        if str(row.get("gasDayStart", "")) <= target_yoy and row.get("full") is not None:
                            last_year_fill = round(float(row["full"]), 1)
                            break
                if last_year_fill is None:
                    # AGSI caps single-request list at 300 days -> direct single-date YoY lookup!
                    yoy_date = (now_utc - timedelta(days=365)).strftime("%Y-%m-%d")
                    yc, yb = http_get(f"https://agsi.gie.eu/api?country=de&date={yoy_date}&size=2", timeout=12, headers=gie_hdr)
                    if yc == 200 and yb:
                        yd = json.loads(yb).get("data", [])
                        if yd and yd[0].get("full") is not None:
                            last_year_fill = round(float(yd[0]["full"]), 1)

                # Monthly 12-month history (one sample per YYYY-MM)
                month_map: dict[str, float] = {}
                for row in gd:
                    ds = str(row.get("gasDayStart", ""))
                    if len(ds) >= 7 and row.get("full") is not None:
                        ym = ds[:7]
                        if ym not in month_map:
                            month_map[ym] = round(float(row["full"]), 1)
                monthly_hist = [[ym, month_map[ym]] for ym in sorted(month_map.keys())[-12:]]

                eu_fill = None
                eu_c, eu_b = http_get("https://agsi.gie.eu/api?type=eu&size=2", timeout=12, headers=gie_hdr)
                if eu_c == 200 and eu_b:
                    eu_d = json.loads(eu_b).get("data", [])
                    if eu_d and eu_d[0].get("full") is not None:
                        eu_fill = round(float(eu_d[0]["full"]), 1)

                lng_de = None
                lng_eu = None
                lng_send_out = None
                if gie_hdr:
                    ac, ab = http_get("https://alsi.gie.eu/api?country=de&size=2", timeout=12, headers=gie_hdr)
                    if ac == 200 and ab:
                        ad = json.loads(ab).get("data", [])
                        if ad:
                            if ad[0].get("full") is not None:
                                lng_de = round(float(ad[0]["full"]), 1)
                            if ad[0].get("sendOut") is not None:
                                lng_send_out = round(float(ad[0]["sendOut"]), 1)
                    aec, aeb = http_get("https://alsi.gie.eu/api?type=eu&size=2", timeout=12, headers=gie_hdr)
                    if aec == 200 and aeb:
                        aed = json.loads(aeb).get("data", [])
                        if aed and aed[0].get("full") is not None:
                            lng_eu = round(float(aed[0]["full"]), 1)

                gas_info = {
                    "fill_pct": round(float(d0["full"]), 1),
                    "twh": round(float(d0.get("gasInStorage") or 0.0), 1),
                    "gas_day": str(d0.get("gasDayStart", "")),
                    "trend_pct": round(float(d0.get("trend") or 0.0), 2),
                    "injection_gwh": round(float(d0.get("injection") or 0.0), 1),
                    "withdrawal_gwh": round(float(d0.get("withdrawal") or 0.0), 1),
                    "eu_fill_pct": eu_fill,
                    "last_year_fill_pct": last_year_fill,
                    "monthly_history": monthly_hist,
                    "lng_fill_pct_de": lng_de,
                    "lng_fill_pct_eu": lng_eu,
                    "lng_send_out_gwh": lng_send_out,
                    "source": "GIE AGSI+ / ALSI+",
                }
    except Exception:
        pass

    # Full-year DE-LU wholesale price records (prev_year cached forever + cur_year daily)
    yearly_records_out: list[dict] = []
    today_iso = now_utc.strftime("%Y-%m-%d")
    for yr in (cur_year, prev_year):
        cached_rec = prev_records.get(yr)
        if yr == prev_year and cached_rec and float(cached_rec.get("avg_spot", 0) or 0) != 0.0:
            yearly_records_out.append(cached_rec)
            continue
        if yr == cur_year and cached_rec and (now_ts - int(cached_rec.get("updated_utc", 0)) < 43200):
            yearly_records_out.append(cached_rec)
            continue
        s_iso = f"{yr}-01-01"
        e_iso = today_iso if yr == cur_year else f"{yr}-12-31"
        p_code, p_body = http_get(f"https://api.energy-charts.info/price?bzn=DE-LU&start={s_iso}&end={e_iso}", timeout=26)
        rec = None
        if p_code == 200 and p_body:
            try:
                pr = json.loads(p_body)
                ts_arr = pr.get("unix_seconds", [])
                val_arr = pr.get("price", [])
                pairs = [(int(t), float(v)) for t, v in zip(ts_arr, val_arr) if v is not None]
                if len(pairs) > 50:
                    dts = []
                    for i in range(len(pairs)):
                        dt_s = (pairs[i + 1][0] - pairs[i][0]) if i + 1 < len(pairs) else (pairs[i][0] - pairs[i - 1][0])
                        dts.append(max(0.25, min(1.0, dt_s / 3600.0)))
                    neg_h = sum(dts[i] for i, (_, v) in enumerate(pairs) if v <= 0.0)
                    min_pair = min(pairs, key=lambda x: x[1])
                    max_pair = max(pairs, key=lambda x: x[1])
                    avg_s = sum(v for _, v in pairs) / len(pairs)
                    rec = {
                        "year": yr,
                        "neg_hours": round(neg_h, 1),
                        "min_spot": round(min_pair[1], 2),
                        "min_ts": min_pair[0],
                        "max_spot": round(max_pair[1], 2),
                        "max_ts": max_pair[0],
                        "avg_spot": round(avg_s, 2),
                        "is_full_year": (yr < cur_year),
                        "updated_utc": now_ts,
                    }
            except Exception:
                pass
        if rec:
            yearly_records_out.append(rec)
        elif cached_rec:
            yearly_records_out.append(cached_rec)
        time.sleep(1.5)

    de_stats = fetch_de_national_stats(now_utc, prev_de_stats, charging_plz)
    merit_order = fetch_de_merit_order_30d(now_utc) or (prev_exp.get("merit_order", []) if isinstance(prev_exp, dict) else [])

    out = {
        "generated_at_utc": now_ts,
        "years": years_out,
        "gas_storage": gas_info,
        "yearly_records": yearly_records_out,
        "de_stats": de_stats,
        "merit_order": merit_order,
    }
    return out, {
        "source_id": "expansion_and_gas",
        "status": "OK" if years_out else "PARTIAL",
        "zones_updated": len(years_out),
        "message": f"{len(years_out)} Ausbau-Jahre · Gas {gas_info.get('fill_pct', '--') if gas_info else '--'} % · {de_stats.get('solar_count', 0)} PV DE",
    }


def _build_mw_slot(ts_sec: int, g: dict[str, float]) -> dict | None:
    sol = round(max(0.0, g.get("solar", 0.0)), 1)
    won = round(max(0.0, g.get("wind_onshore", 0.0)), 1)
    wof = round(max(0.0, g.get("wind_offshore", 0.0)), 1)
    hyd = round(max(0.0, g.get("hydro", 0.0)), 1)
    bio = round(max(0.0, g.get("biomass", 0.0)), 1)
    nuc = round(max(0.0, g.get("nuclear", 0.0)), 1)
    gas = round(max(0.0, g.get("gas", 0.0)), 1)
    hc = round(max(0.0, g.get("hard_coal", 0.0)), 1)
    oil = round(max(0.0, g.get("oil", 0.0)), 1)
    bat = round(g.get("battery", 0.0), 1)
    oth = round(max(0.0, g.get("other", 0.0)), 1)
    tot_gen = sol + won + wof + hyd + bio + nuc + gas + hc + oil + oth + max(0.0, bat)
    if tot_gen <= 5.0:
        return None
    load_mw = round(g.get("load", tot_gen), 1)
    res_mw = round(max(0.0, load_mw - sol - won - wof), 1)
    ren_pct = round(((sol + won + wof + hyd + bio) / tot_gen) * 100.0, 1)
    slot = {
        "ts": ts_sec,
        "sol": sol,
        "won": won,
        "wof": wof,
        "hyd": hyd,
        "bio": bio,
        "nuc": nuc,
        "gas": gas,
        "hc": hc,
        "oil": oil,
        "bat": bat,
        "oth": oth,
        "load": load_mw,
        "res": res_mw,
        "ren": ren_pct,
    }
    if "net_import" in g:
        slot["im"] = round(g["net_import"], 1)
    return slot


def fetch_openelectricity_au(
    api_key: str,
    now_utc: datetime,
    prev_au_detail: dict | None = None,
) -> tuple[list[dict], dict | None, dict]:
    """
    Fetches AU NEM & WEM 24h hourly generation mixes & summaries via Open Electricity API v4 (CC BY-NC 4.0).
    Only compact summary values are stored and strictly AES-256 encrypted via Option A (no raw bulk distribution!).
    """
    if not api_key:
        return [], prev_au_detail, {"source_id": "openelectricity", "status": "SKIPPED", "zones_updated": 0, "message": "Kein Key"}

    hdrs = {"Authorization": f"Bearer {api_key}"}
    ft_map = {
        "solar": "solar",
        "wind": "wind_onshore",
        "hydro": "hydro",
        "bioenergy": "biomass",
        "coal": "hard_coal",
        "gas": "gas",
        "distillate": "oil",
        "oil": "oil",
    }
    zones_out = []
    regions_out = []
    for net, zid, reg_id, name_de in (
        ("NEM", "AU-NEM", "NEM", "Australien Ost/Süd (NEM)"),
        ("WEM", "AU-WEM", "WEM", "Australien West (WEM)"),
    ):
        url = f"https://api.openelectricity.org.au/v4/data/network/{net}?metrics=power&interval=1h&secondary_grouping=fueltech_group&limit=24"
        code, body = http_get(url, timeout=20, headers=hdrs)
        if code != 200 or not body:
            continue
        try:
            root = json.loads(body)
            by_ts: dict[int, dict[str, float]] = {}
            for block in root.get("data", []):
                for res in block.get("results", []):
                    cols = res.get("columns", {}) if isinstance(res.get("columns"), dict) else {}
                    ft = str(cols.get("fueltech_group") or res.get("name") or "").lower()
                    is_charge = "charging" in ft or "pumps" in ft
                    is_discharge = "discharging" in ft or ft == "battery"
                    mapped = None
                    if not is_charge and not is_discharge:
                        mapped = ft_map.get(ft)
                        if not mapped and "solar" in ft:
                            mapped = "solar"
                        elif not mapped and "wind" in ft:
                            mapped = "wind_onshore"
                        elif not mapped and "coal" in ft:
                            mapped = "hard_coal"
                        elif not mapped and "gas" in ft:
                            mapped = "gas"
                        elif not mapped and "hydro" in ft:
                            mapped = "hydro"
                        elif not mapped and "bio" in ft:
                            mapped = "biomass"
                    for p in res.get("data", []):
                        if not (isinstance(p, list) and len(p) >= 2 and p[1] is not None):
                            continue
                        try:
                            ts_s = int(datetime.fromisoformat(str(p[0]).replace("Z", "+00:00")).timestamp())
                        except Exception:
                            continue
                        val = float(p[1])
                        slot_g = by_ts.setdefault(ts_s, {})
                        if is_charge:
                            slot_g["battery"] = slot_g.get("battery", 0.0) - abs(val)
                        elif is_discharge:
                            slot_g["battery"] = slot_g.get("battery", 0.0) + max(0.0, val)
                        elif mapped:
                            slot_g[mapped] = slot_g.get(mapped, 0.0) + max(0.0, val)

            sorted_ts = sorted(by_ts.keys())[-24:]
            gen_slots = []
            latest_gen_dict: dict[str, float] = {}
            for ts_s in sorted_ts:
                g = by_ts[ts_s]
                sl = _build_mw_slot(ts_s, g)
                if sl:
                    gen_slots.append(sl)
                    latest_gen_dict = {kk: vv for kk, vv in g.items() if kk != "battery" and vv >= 0.0}

            metrics = compute_mix_metrics(latest_gen_dict)
            if metrics:
                zones_out.append({
                    "zone_id": zid,
                    "name_de": name_de,
                    "country_code": "AU",
                    "region": "GLOBAL",
                    "data_tier": "LIVE",
                    "updated_utc": int(now_utc.timestamp()),
                    **metrics,
                    "source": "Open Electricity (CC BY-NC 4.0)",
                })
                if gen_slots:
                    regions_out.append({
                        "id": reg_id,
                        "name_de": name_de,
                        "updated_utc": gen_slots[-1]["ts"],
                        **metrics,
                        "generation": gen_slots,
                    })
        except Exception:
            pass

    au_detail = {
        "source": "Open Electricity (CC BY-NC 4.0)",
        "unit_is_percent": False,
        "regions": regions_out,
    } if regions_out else prev_au_detail

    # Fetch AU-NEM hourly wholesale price (AUD/MWh) when NEM region succeeded (stays well within 600 req/day)
    if au_detail and isinstance(au_detail.get("regions"), list):
        nem_reg = next((r for r in au_detail["regions"] if r.get("id") == "NEM"), None)
        if nem_reg is not None:
            p_url = "https://api.openelectricity.org.au/v4/market/network/NEM?metrics=price&interval=1h&limit=24"
            p_code, p_body = http_get(p_url, timeout=18, headers=hdrs)
            p_slots: list[list] = []
            if p_code == 200 and p_body:
                try:
                    proot = json.loads(p_body)
                    by_p_ts: dict[int, list[float]] = {}
                    for block in proot.get("data", []):
                        for res in block.get("results", []):
                            for pt in res.get("data", []):
                                if isinstance(pt, list) and len(pt) >= 2 and pt[1] is not None:
                                    try:
                                        ts_s = int(datetime.fromisoformat(str(pt[0]).replace("Z", "+00:00")).timestamp())
                                        by_p_ts.setdefault(ts_s, []).append(float(pt[1]))
                                    except Exception:
                                        pass
                    for ts_s in sorted(by_p_ts.keys())[-24:]:
                        vals = by_p_ts[ts_s]
                        p_slots.append([ts_s, round(sum(vals) / len(vals), 2)])
                except Exception:
                    p_slots = []
            if not p_slots and isinstance(prev_au_detail, dict):
                prev_nem = next((r for r in prev_au_detail.get("regions", []) if r.get("id") == "NEM"), None)
                if prev_nem and prev_nem.get("price_slots"):
                    p_slots = prev_nem["price_slots"]
            if p_slots:
                nem_reg["price_currency"] = "AUD"
                nem_reg["price_source"] = "Open Electricity NEM (AUD/MWh)"
                nem_reg["price_slots"] = p_slots

    return zones_out, au_detail, {
        "source_id": "openelectricity",
        "status": "OK" if zones_out else ("PARTIAL" if prev_au_detail else "ERROR"),
        "zones_updated": len(zones_out),
        "message": f"{len(zones_out)} AU-Netze 24h Live" if zones_out else "Keine AU-Daten",
    }


def fetch_canada_live(now_utc: datetime, prev_ca_detail: dict | None = None) -> tuple[dict | None, dict | None, dict]:
    """Fetches keyless live Canadian grid mixes from IESO Ontario (XML) + Hydro-Québec (JSON)."""
    ca_regions: list[dict] = []
    combined_latest: dict[str, float] = {}

    # 1. Ontario IESO (hourly generator output XML)
    on_code, on_xml = http_get("https://reports-public.ieso.ca/public/GenOutputCapability/PUB_GenOutputCapability.xml", timeout=22)
    if on_code == 200 and on_xml:
        try:
            root = ET.fromstring(on_xml)
            report_date_str = ""
            for el in root.iter():
                if el.tag.split("}")[-1] == "Date" and el.text:
                    report_date_str = el.text.strip()[:10]
                    break
            if report_date_str:
                base_dt = datetime.strptime(report_date_str, "%Y-%m-%d").replace(tzinfo=ZoneInfo("America/Toronto"))
                on_by_hr: dict[int, dict[str, float]] = {}
                on_map = {
                    "NUCLEAR": "nuclear",
                    "HYDRO": "hydro",
                    "GAS": "gas",
                    "WIND": "wind_onshore",
                    "SOLAR": "solar",
                    "BIOFUEL": "biomass",
                }
                for el in root.iter():
                    if el.tag.split("}")[-1] != "Generator":
                        continue
                    ftype = ""
                    outputs: list[tuple[int, float]] = []
                    for ch in el:
                        t = ch.tag.split("}")[-1]
                        if t == "FuelType" and ch.text:
                            ftype = ch.text.strip().upper()
                        elif t == "Outputs":
                            for out_el in ch:
                                if out_el.tag.split("}")[-1] != "Output":
                                    continue
                                hr_v = None
                                mw_v = None
                                for och in out_el:
                                    ot = och.tag.split("}")[-1]
                                    if ot == "Hour" and och.text:
                                        hr_v = int(och.text.strip())
                                    elif ot == "EnergyMW" and och.text:
                                        mw_v = float(och.text.strip())
                                if hr_v is not None and mw_v is not None:
                                    outputs.append((hr_v, mw_v))
                    mapped = on_map.get(ftype)
                    if not mapped or not outputs:
                        continue
                    for hr_v, mw_v in outputs:
                        if mw_v > 0.0:
                            ts_s = int((base_dt + timedelta(hours=max(0, hr_v - 1))).astimezone(timezone.utc).timestamp())
                            d = on_by_hr.setdefault(ts_s, {})
                            d[mapped] = d.get(mapped, 0.0) + mw_v
                on_slots = []
                latest_on = {}
                for ts_s in sorted(on_by_hr.keys())[-24:]:
                    g = on_by_hr[ts_s]
                    sl = _build_mw_slot(ts_s, g)
                    if sl:
                        on_slots.append(sl)
                        latest_on = g
                m_on = compute_mix_metrics(latest_on)
                if m_on and on_slots:
                    for k, v in latest_on.items():
                        combined_latest[k] = combined_latest.get(k, 0.0) + v
                    # Fetch live IESO Ontario 5-min zonal price XML & merge into rolling 24h hourly CAD/MWh
                    prev_on_prices: dict[int, float] = {}
                    if isinstance(prev_ca_detail, dict):
                        prev_on_reg = next((r for r in prev_ca_detail.get("regions", []) if r.get("id") == "CA-ON"), None)
                        if isinstance(prev_on_reg, dict):
                            for pair in prev_on_reg.get("price_slots", []):
                                if isinstance(pair, list) and len(pair) >= 2:
                                    prev_on_prices[int(pair[0])] = float(pair[1])
                    zp_code, zp_xml = http_get("https://reports-public.ieso.ca/public/RealtimeOntarioZonalPrice/PUB_RealtimeOntarioZonalPrice.xml", timeout=15)
                    if zp_code == 200 and zp_xml:
                        try:
                            zroot = ET.fromstring(zp_xml)
                            d_date, d_hour = "", None
                            lmp_vals = []
                            for zel in zroot.iter():
                                zt = zel.tag.split("}")[-1]
                                if zt == "DeliveryDate" and zel.text:
                                    d_date = zel.text.strip()[:10]
                                elif zt == "DeliveryHour" and zel.text:
                                    d_hour = int(zel.text.strip())
                                elif zt == "LmpCap" and zel.text and zel.text.strip():
                                    try:
                                        lmp_vals.append(float(zel.text.strip()))
                                    except Exception:
                                        pass
                            if d_date and d_hour is not None and lmp_vals:
                                est_tz = ZoneInfo("America/Toronto")
                                h_dt = datetime.strptime(d_date, "%Y-%m-%d").replace(tzinfo=est_tz) + timedelta(hours=max(0, d_hour - 1))
                                h_ts = int(h_dt.astimezone(timezone.utc).timestamp())
                                prev_on_prices[h_ts] = round(sum(lmp_vals) / len(lmp_vals), 2)
                        except Exception:
                            pass
                    on_price_slots = [[t, prev_on_prices[t]] for t in sorted(prev_on_prices.keys())[-24:]]
                    on_entry = {
                        "id": "CA-ON",
                        "name_de": "Ontario (IESO)",
                        "updated_utc": on_slots[-1]["ts"],
                        **m_on,
                        "generation": on_slots,
                    }
                    if on_price_slots:
                        on_entry["price_currency"] = "CAD"
                        on_entry["price_source"] = "IESO Ontario Zonal Price (CAD/MWh)"
                        on_entry["price_slots"] = on_price_slots
                    ca_regions.append(on_entry)
        except Exception:
            pass

    # 2. Québec Hydro-Québec open data JSON
    qc_code, qc_body = http_get("https://www.hydroquebec.com/data/documents-donnees/donnees-ouvertes/json/production.json", timeout=18)
    if qc_code == 200 and qc_body:
        try:
            qc_json = json.loads(qc_body)
            details = qc_json.get("details", [])
            qc_by_hr: dict[int, dict[str, float]] = {}
            qc_tz = ZoneInfo("America/Toronto")
            for row in details:
                d_str = str(row.get("date", "")).strip()
                vals = row.get("valeurs") or {}
                if not d_str or not isinstance(vals, dict):
                    continue
                try:
                    dt = datetime.fromisoformat(d_str.replace("Z", "+00:00"))
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=qc_tz)
                    ts_h = (int(dt.astimezone(timezone.utc).timestamp()) // 3600) * 3600
                except Exception:
                    continue
                g = {
                    "hydro": max(0.0, float(vals.get("hydraulique") or 0.0)),
                    "wind_onshore": max(0.0, float(vals.get("eolien") or 0.0)),
                    "solar": max(0.0, float(vals.get("solaire") or 0.0)),
                    "gas": max(0.0, float(vals.get("thermique") or 0.0)),
                    "other": max(0.0, float(vals.get("autres") or 0.0)),
                }
                if sum(g.values()) > 50.0:
                    qc_by_hr[ts_h] = g
            qc_slots = []
            latest_qc = {}
            for ts_s in sorted(qc_by_hr.keys())[-24:]:
                g = qc_by_hr[ts_s]
                sl = _build_mw_slot(ts_s, g)
                if sl:
                    qc_slots.append(sl)
                    latest_qc = g
            m_qc = compute_mix_metrics(latest_qc)
            if m_qc and qc_slots:
                for k, v in latest_qc.items():
                    combined_latest[k] = combined_latest.get(k, 0.0) + v
                ca_regions.append({
                    "id": "CA-QC",
                    "name_de": "Québec (Hydro-Québec)",
                    "updated_utc": qc_slots[-1]["ts"],
                    **m_qc,
                    "generation": qc_slots,
                })
        except Exception:
            pass

    ca_metrics = compute_mix_metrics(combined_latest)
    ca_snap = None
    if ca_metrics:
        ca_snap = {
            "zone_id": "CA",
            "name_de": "Kanada",
            "country_code": "CA",
            "region": "GLOBAL",
            "data_tier": "LIVE",
            "updated_utc": int(now_utc.timestamp()),
            **ca_metrics,
            "source": "IESO Ontario & Hydro-Québec",
        }
    ca_detail = {
        "source": "IESO Ontario & Hydro-Québec (Open Data)",
        "unit_is_percent": False,
        "regions": ca_regions,
    } if ca_regions else prev_ca_detail
    status = "OK" if ca_snap and len(ca_regions) >= 2 else ("PARTIAL" if (ca_snap or ca_detail) else "ERROR")
    return ca_snap, ca_detail, {
        "source_id": "canada_live",
        "status": status,
        "zones_updated": len(ca_regions),
        "message": f"Kanada: {len(ca_regions)} Netzregionen live" if ca_regions else "Kanada nicht erreichbar",
    }


def _parse_num_clean(raw) -> float | None:
    s = re.sub(r"<[^>]+>", "", str(raw or "")).replace(",", "").strip()
    m = re.search(r"-?\d+(?:\.\d+)?", s)
    if not m:
        return None
    try:
        return float(m.group(0))
    except Exception:
        return None


def fetch_taiwan_live(now_utc: datetime, prev_tw_detail: dict | None = None) -> tuple[dict | None, dict | None, dict]:
    """Fetches keyless 10-min live Taiwan generation mix from Taipower Open Data & builds a 24h rolling history."""
    code, body = http_get(
        "https://service.taipower.com.tw/data/opendata/apply/file/d006001/001.json",
        timeout=28,
        headers={"Accept": "application/json", "User-Agent": "Mozilla/5.0"},
    )
    if code != 200 or not body:
        time.sleep(2.0)
        code, body = http_get(
            "https://service.taipower.com.tw/data/opendata/apply/file/d006001/001.json",
            timeout=28,
            headers={"Accept": "application/json", "User-Agent": "Mozilla/5.0"},
        )
    if code != 200 or not body:
        return None, prev_tw_detail, {"source_id": "taipower_tw", "status": "ERROR" if not prev_tw_detail else "PARTIAL", "zones_updated": 0, "message": f"HTTP {code}"}
    try:
        root = json.loads(body.lstrip("\ufeff"))
        rows = root.get("aaData", [])
        gen_mw: dict[str, float] = {}
        bat_mw = 0.0
        for row in rows:
            if isinstance(row, dict):
                cat = re.sub(r"<[^>]+>", "", str(row.get("機組類型") or row.get("fuel") or "")).strip()
                unit = re.sub(r"<[^>]+>", "", str(row.get("機組名稱") or row.get("name") or "")).strip()
                mw = _parse_num_clean(row.get("淨發電量(MW)") or row.get("net_mw") or row.get("value"))
            elif isinstance(row, list) and len(row) >= 4:
                cat = re.sub(r"<[^>]+>", "", str(row[0])).strip()
                unit = re.sub(r"<[^>]+>", "", str(row[1])).strip()
                mw = _parse_num_clean(row[3])
            else:
                continue
            if mw is None:
                continue
            if "抽蓄負載" in cat or "儲能負載" in cat:
                bat_mw -= abs(mw)
            elif "儲能" in cat:
                bat_mw += max(0.0, mw)
            elif mw <= 0.0:
                continue
            elif "核能" in cat:
                gen_mw["nuclear"] = gen_mw.get("nuclear", 0.0) + mw
            elif "燃煤" in cat or "汽電共生" in cat:
                gen_mw["hard_coal"] = gen_mw.get("hard_coal", 0.0) + mw
            elif "燃氣" in cat or "複循環" in cat:
                gen_mw["gas"] = gen_mw.get("gas", 0.0) + mw
            elif "燃油" in cat or "輕油" in cat or "柴油" in cat:
                gen_mw["oil"] = gen_mw.get("oil", 0.0) + mw
            elif "水力" in cat or "抽蓄發電" in cat:
                gen_mw["hydro"] = gen_mw.get("hydro", 0.0) + mw
            elif "風力" in cat:
                gen_mw["wind_onshore"] = gen_mw.get("wind_onshore", 0.0) + mw
            elif "太陽能" in cat:
                gen_mw["solar"] = gen_mw.get("solar", 0.0) + mw
            elif "生質" in cat or "地熱" in cat:
                gen_mw["biomass"] = gen_mw.get("biomass", 0.0) + mw
            else:
                gen_mw["other"] = gen_mw.get("other", 0.0) + mw

        metrics = compute_mix_metrics(gen_mw)
        if not metrics:
            return None, prev_tw_detail, {"source_id": "taipower_tw", "status": "ERROR", "zones_updated": 0, "message": "TW Mix leer"}

        slot_dict = dict(gen_mw)
        if abs(bat_mw) > 0.1:
            slot_dict["battery"] = bat_mw
        bucket_ts = (int(now_utc.timestamp()) // 1800) * 1800
        cur_slot = _build_mw_slot(bucket_ts, slot_dict)

        prev_slots = []
        if isinstance(prev_tw_detail, dict) and prev_tw_detail.get("regions"):
            prev_slots = list(prev_tw_detail["regions"][0].get("generation", []))
        slot_by_ts = {int(s["ts"]): s for s in prev_slots if isinstance(s, dict) and "ts" in s}
        if cur_slot:
            slot_by_ts[bucket_ts] = cur_slot
        rolling = [slot_by_ts[t] for t in sorted(slot_by_ts.keys())[-48:]]

        tw_snap = {
            "zone_id": "TW",
            "name_de": "Taiwan",
            "country_code": "TW",
            "region": "GLOBAL",
            "data_tier": "LIVE",
            "updated_utc": int(now_utc.timestamp()),
            **metrics,
            "source": "Taipower Open Data",
        }
        tw_detail = {
            "source": "Taipower Open Data",
            "unit_is_percent": False,
            "regions": [{
                "id": "TW",
                "name_de": "Taiwan (Taipower)",
                "updated_utc": bucket_ts,
                **metrics,
                "generation": rolling,
            }],
        }
        return tw_snap, tw_detail, {"source_id": "taipower_tw", "status": "OK", "zones_updated": 1, "message": f"Taiwan 10-Min Live ({len(rolling)} Slots)"}
    except Exception as e:
        return None, prev_tw_detail, {"source_id": "taipower_tw", "status": "ERROR", "zones_updated": 0, "message": str(e)}


def fetch_argentina_cammesa(now_utc: datetime, prev_ar_detail: dict | None = None) -> tuple[dict | None, dict | None, dict]:
    """Fetches keyless 5-min live generation mix for Argentina (SADI) from CAMMESA Open Data."""
    url = "https://api.cammesa.com/demanda-svc/generacion/ObtieneGeneracioEnergiaPorRegion?id_region=1002"
    code, body = http_get(url, timeout=20, headers={"Accept": "application/json"})
    if code != 200 or not body:
        return None, prev_ar_detail, {
            "source_id": "cammesa_ar",
            "status": "PARTIAL" if prev_ar_detail else "ERROR",
            "zones_updated": 0,
            "message": f"CAMMESA HTTP {code}",
        }
    try:
        rows = json.loads(body)
        if not isinstance(rows, list):
            raise ValueError("CAMMESA format unexpected")
        by_ts: dict[int, tuple[dict, dict]] = {}
        for r in rows:
            if not isinstance(r, dict):
                continue
            if "hidraulico" not in r or "termico" not in r:
                continue
            hyd = float(r.get("hidraulico") or 0.0)
            term = float(r.get("termico") or 0.0)
            nuc = float(r.get("nuclear") or 0.0)
            ren_mw = float(r.get("renovable") or 0.0)
            imp = float(r.get("importacion") or 0.0)
            if hyd + term < 1000.0:
                continue
            f_str = str(r.get("fecha", "")).strip()
            if not f_str:
                continue
            norm_iso = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", f_str)
            dt = datetime.fromisoformat(norm_iso)
            ts = int(dt.astimezone(timezone.utc).timestamp())
            gen_map = {
                "hydro": hyd,
                "gas": term * 0.85,
                "oil": term * 0.15,
                "nuclear": nuc,
                "wind_onshore": ren_mw * 0.75,
                "solar": ren_mw * 0.25,
                "net_import": imp,
                "load": hyd + term + nuc + ren_mw + imp,
            }
            slot = _build_mw_slot(ts, gen_map)
            if slot:
                by_ts[ts] = (slot, gen_map)
        if not by_ts:
            return None, prev_ar_detail, {"source_id": "cammesa_ar", "status": "ERROR", "zones_updated": 0, "message": "CAMMESA Mix leer"}

        sorted_ts = sorted(by_ts.keys())
        cutoff = sorted_ts[-1] - 86400
        recent_ts = [t for t in sorted_ts if t >= cutoff]
        step = max(1, len(recent_ts) // 36)
        slots = [by_ts[t][0] for idx, t in enumerate(recent_ts) if idx % step == 0 or idx == len(recent_ts) - 1]
        latest_ts = sorted_ts[-1]
        latest_gen_map = {k: v for k, v in by_ts[latest_ts][1].items() if k not in ("load", "net_import")}
        metrics = compute_mix_metrics(latest_gen_map)
        if not metrics:
            return None, prev_ar_detail, {"source_id": "cammesa_ar", "status": "ERROR", "zones_updated": 0, "message": "CAMMESA Metrik leer"}

        ar_snap = {
            "zone_id": "AR",
            "name_de": "Argentinien",
            "country_code": "AR",
            "region": "GLOBAL",
            "data_tier": "LIVE",
            "updated_utc": int(now_utc.timestamp()),
            **metrics,
            "source": "CAMMESA (5-Min Live)",
        }
        ar_detail = {
            "source": "CAMMESA Open Data (Argentinien · 5-Min Live)",
            "unit_is_percent": False,
            "regions": [{
                "id": "AR",
                "name_de": "Argentinien Gesamt (SADI)",
                "updated_utc": latest_ts,
                **metrics,
                "generation": slots,
            }],
        }
        return ar_snap, ar_detail, {
            "source_id": "cammesa_ar",
            "status": "OK",
            "zones_updated": 1,
            "message": f"Argentinien Live ({len(slots)} Slots)",
        }
    except Exception as e:
        return None, prev_ar_detail, {"source_id": "cammesa_ar", "status": "ERROR", "zones_updated": 0, "message": str(e)}


def fetch_brazil_ons(now_utc: datetime, prev_br_detail: dict | None = None) -> tuple[dict | None, dict | None, dict]:
    """Fetches hourly Brazil subsystem generation & load from ONS AWS S3 Open Data (CC BY 4.0) via Range request."""
    url = f"https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/balanco_energia_subsistema_ho/BALANCO_ENERGIA_SUBSISTEMA_{now_utc.year}.csv"
    code, body = http_get(url, timeout=24, headers={"Range": "bytes=-280000"})
    if (code not in (200, 206) or not body) and now_utc.month == 1:
        url_prev = f"https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/balanco_energia_subsistema_ho/BALANCO_ENERGIA_SUBSISTEMA_{now_utc.year - 1}.csv"
        code, body = http_get(url_prev, timeout=24, headers={"Range": "bytes=-280000"})
    if code not in (200, 206) or not body:
        return None, prev_br_detail, {
            "source_id": "ons_br",
            "status": "PARTIAL" if prev_br_detail else "ERROR",
            "zones_updated": 0,
            "message": f"ONS S3 HTTP {code}",
        }
    try:
        lines = body.splitlines()
        if code == 206 and len(lines) > 1:
            lines = lines[1:]  # drop first truncated line from byte Range slice
        subsystems = {
            "SIN": "Brasilien Gesamt (SIN)",
            "SE": "Südost / Mitte-West (SP/Rio)",
            "NE": "Nordost (Wind & Solar)",
            "S": "Süden (Wasser)",
            "N": "Norden (Amazonas)",
        }
        per_sub: dict[str, dict[int, tuple[dict, dict]]] = {k: {} for k in subsystems}
        br_tz = ZoneInfo("America/Sao_Paulo")
        for line in lines:
            parts = line.split(";")
            if len(parts) < 9:
                continue
            sid = parts[0].strip().upper()
            if sid not in subsystems:
                continue
            ts_str = parts[2].strip()
            try:
                dt = datetime.strptime(ts_str[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=br_tz)
                ts = int(dt.astimezone(timezone.utc).timestamp())
                hyd = max(0.0, float(parts[3]))
                term = max(0.0, float(parts[4]))
                won = max(0.0, float(parts[5]))
                sol = max(0.0, float(parts[6]))
                load = max(0.0, float(parts[7]))
                imp = float(parts[8])
            except Exception:
                continue
            gen_map = {
                "hydro": hyd,
                "wind_onshore": won,
                "solar": sol,
                "gas": term * 0.70,
                "biomass": term * 0.20,
                "hard_coal": term * 0.10,
                "load": load if load > 5.0 else (hyd + term + won + sol),
                "net_import": imp,
            }
            slot = _build_mw_slot(ts, gen_map)
            if slot:
                per_sub[sid][ts] = (slot, gen_map)

        regions_out = []
        sin_metrics: dict | None = None
        sin_updated = int(now_utc.timestamp())
        for sid, label in subsystems.items():
            tmap = per_sub[sid]
            if not tmap:
                continue
            sorted_ts = sorted(tmap.keys())[-24:]
            slots = [tmap[t][0] for t in sorted_ts]
            latest_t = sorted_ts[-1]
            latest_mix = {k: v for k, v in tmap[latest_t][1].items() if k not in ("load", "net_import")}
            m = compute_mix_metrics(latest_mix)
            if not m:
                continue
            if sid == "SIN":
                sin_metrics = m
                sin_updated = latest_t
            regions_out.append({
                "id": sid,
                "name_de": label,
                "updated_utc": latest_t,
                **m,
                "generation": slots,
            })

        if not sin_metrics or not regions_out:
            return None, prev_br_detail, {"source_id": "ons_br", "status": "ERROR", "zones_updated": 0, "message": "ONS Brasilien leer"}

        br_snap = {
            "zone_id": "BR",
            "name_de": "Brasilien",
            "country_code": "BR",
            "region": "GLOBAL",
            "data_tier": "LIVE",
            "updated_utc": sin_updated,
            **sin_metrics,
            "source": "ONS Open Data (CC BY 4.0 · 5 Regionen)",
        }
        br_detail = {
            "source": "ONS Open Data Brasilien (CC BY 4.0)",
            "unit_is_percent": False,
            "regions": regions_out,
        }
        return br_snap, br_detail, {
            "source_id": "ons_br",
            "status": "OK",
            "zones_updated": len(regions_out),
            "message": f"Brasilien ONS: {len(regions_out)} Teilnetze aktiv",
        }
    except Exception as e:
        return None, prev_br_detail, {"source_id": "ons_br", "status": "ERROR", "zones_updated": 0, "message": str(e)}


def fetch_new_zealand_em6(now_utc: datetime, prev_nz_detail: dict | None = None) -> tuple[dict | None, dict | None, dict]:
    """Fetches keyless 30-min live CO2 & renewables from em6 / Transpower NZ & maintains 24h rolling history."""
    url = "https://api.em6.co.nz/ords/em6/data_api/current_carbon_intensity"
    code, body = http_get(url, timeout=16, headers={"Accept": "application/json"})
    if code != 200 or not body:
        return None, prev_nz_detail, {
            "source_id": "em6_nz",
            "status": "PARTIAL" if prev_nz_detail else "ERROR",
            "zones_updated": 0,
            "message": f"NZ em6 HTTP {code}",
        }
    try:
        items = json.loads(body).get("items", [])
        if not items:
            return None, prev_nz_detail, {"source_id": "em6_nz", "status": "ERROR", "zones_updated": 0, "message": "NZ em6 leer"}

        prev_slots = []
        if isinstance(prev_nz_detail, dict) and prev_nz_detail.get("regions"):
            prev_slots = list(prev_nz_detail["regions"][0].get("generation", []))
        slot_by_ts = {int(s["ts"]): s for s in prev_slots if isinstance(s, dict) and "ts" in s}

        latest_item = None
        latest_ts = 0
        for item in items:
            ts_str = str(item.get("timestamp", "")).strip()
            if not ts_str:
                continue
            dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
            ts = int(dt.timestamp())
            ren_pct = max(0.0, min(100.0, float(item.get("nz_renewable") or 85.0)))
            co2_direct = float(item.get("nz_carbon_gkwh") or 50.0)
            fos_pct = max(0.0, 100.0 - ren_pct)
            # Represent NZ live percentages cleanly (Geo + Bio bundled in bio/geothermal, Hydro + Wind primary)
            slot = {
                "ts": ts,
                "sol": round(ren_pct * 0.02, 1),
                "won": round(ren_pct * 0.13, 1),
                "wof": 0.0,
                "hyd": round(ren_pct * 0.63, 1),
                "bio": round(ren_pct * 0.22, 1),
                "nuc": 0.0,
                "gas": round(fos_pct * 0.80, 1),
                "hc": round(fos_pct * 0.20, 1),
                "oil": 0.0,
                "bat": 0.0,
                "oth": 0.0,
                "load": 100.0,
                "res": round(max(0.0, 100.0 - ren_pct * 0.15), 1),
                "ren": round(ren_pct, 1),
            }
            slot_by_ts[ts] = slot
            if ts > latest_ts:
                latest_ts = ts
                latest_item = (ts, ren_pct, co2_direct)

        if latest_item is None:
            return None, prev_nz_detail, {"source_id": "em6_nz", "status": "ERROR", "zones_updated": 0, "message": "NZ em6 Zeitstempel fehlt"}

        rolling = [slot_by_ts[t] for t in sorted(slot_by_ts.keys())[-48:]]
        # Fetch keyless live NZ regional wholesale prices (NZD/MWh) & keep 48-interval rolling history
        prev_nz_prices: dict[int, float] = {}
        if isinstance(prev_nz_detail, dict) and prev_nz_detail.get("regions"):
            for pair in prev_nz_detail["regions"][0].get("price_slots", []):
                if isinstance(pair, list) and len(pair) >= 2:
                    prev_nz_prices[int(pair[0])] = float(pair[1])
        np_code, np_body = http_get("https://api.em6.co.nz/ords/em6/data_api/region/price", timeout=14, headers={"Accept": "application/json"})
        if np_code == 200 and np_body:
            try:
                p_items = json.loads(np_body).get("items", [])
                by_nz_ts: dict[int, list[float]] = {}
                for pit in p_items:
                    pts = str(pit.get("timestamp", "")).strip()
                    pval = pit.get("price")
                    if pts and pval is not None:
                        p_ts = int(datetime.fromisoformat(pts.replace("Z", "+00:00")).timestamp())
                        by_nz_ts.setdefault(p_ts, []).append(float(pval))
                for p_ts, p_list in by_nz_ts.items():
                    if p_list:
                        prev_nz_prices[p_ts] = round(sum(p_list) / len(p_list), 2)
            except Exception:
                pass
        nz_price_slots = [[t, prev_nz_prices[t]] for t in sorted(prev_nz_prices.keys())[-48:]]

        _, ren_pct, co2_direct = latest_item
        co2_life = round(co2_direct * 1.12, 1)
        nz_snap = {
            "zone_id": "NZ",
            "name_de": "Neuseeland",
            "country_code": "NZ",
            "region": "GLOBAL",
            "data_tier": "LIVE",
            "updated_utc": int(now_utc.timestamp()),
            "co2_lifecycle": co2_life,
            "co2_direct": round(co2_direct, 1),
            "ren_pct": round(ren_pct, 1),
            "carbon_free_pct": round(ren_pct, 1),
            "dominant_source": "hydro",
            "source": "em6 / Transpower NZ (30-Min Live)",
        }
        nz_reg_entry = {
            "id": "NZ",
            "name_de": "Neuseeland (Transpower / em6)",
            "updated_utc": latest_ts,
            "co2_lifecycle": co2_life,
            "co2_direct": round(co2_direct, 1),
            "ren_pct": round(ren_pct, 1),
            "carbon_free_pct": round(ren_pct, 1),
            "dominant_source": "hydro",
            "generation": rolling,
        }
        if nz_price_slots:
            nz_reg_entry["price_currency"] = "NZD"
            nz_reg_entry["price_source"] = "em6 / Transpower NZ Ø (NZD/MWh)"
            nz_reg_entry["price_slots"] = nz_price_slots
        nz_detail = {
            "source": "em6 / Transpower Neuseeland (30-Min Live · Anteile in %)",
            "unit_is_percent": True,
            "regions": [nz_reg_entry],
        }
        return nz_snap, nz_detail, {
            "source_id": "em6_nz",
            "status": "OK",
            "zones_updated": 1,
            "message": f"Neuseeland 30-Min Live ({len(rolling)} Slots)",
        }
    except Exception as e:
        return None, prev_nz_detail, {"source_id": "em6_nz", "status": "ERROR", "zones_updated": 0, "message": str(e)}


ISO3_TO_ISO2 = {
    "AFG": "AF", "ALA": "AX", "ALB": "AL", "DZA": "DZ", "AND": "AD", "AGO": "AO", "ARG": "AR",
    "ARM": "AM", "AUS": "AU", "AUT": "AT", "AZE": "AZ", "BHS": "BS", "BHR": "BH", "BGD": "BD",
    "BLR": "BY", "BEL": "BE", "BLZ": "BZ", "BEN": "BJ", "BTN": "BT", "BOL": "BO", "BIH": "BA",
    "BWA": "BW", "BRA": "BR", "BRN": "BN", "BGR": "BG", "BFA": "BF", "BDI": "BI", "KHM": "KH",
    "CMR": "CM", "CAN": "CA", "CPV": "CV", "CAF": "CF", "TCD": "TD", "CHL": "CL", "CHN": "CN",
    "COL": "CO", "COG": "CG", "COD": "CD", "CRI": "CR", "CIV": "CI", "HRV": "HR", "CUB": "CU",
    "CYP": "CY", "CZE": "CZ", "DNK": "DK", "DJI": "DJ", "DOM": "DO", "ECU": "EC", "EGY": "EG",
    "SLV": "SV", "GNQ": "GQ", "ERI": "ER", "EST": "EE", "SWZ": "SZ", "ETH": "ET", "FLK": "FK",
    "FRO": "FO", "FJI": "FJ", "FIN": "FI", "FRA": "FR", "GAB": "GA", "GMB": "GM", "GEO": "GE",
    "DEU": "DE", "GHA": "GH", "GRC": "GR", "GRL": "GL", "GTM": "GT", "GIN": "GN", "GNB": "GW",
    "GUY": "GY", "HTI": "HT", "HND": "HN", "HUN": "HU", "ISL": "IS", "IND": "IN", "IDN": "ID",
    "IRN": "IR", "IRQ": "IQ", "IRL": "IE", "IMN": "IM", "ISR": "IL", "ITA": "IT", "JAM": "JM",
    "JPN": "JP", "JOR": "JO", "KAZ": "KZ", "KEN": "KE", "PRK": "KP", "KOR": "KR", "OWID_KOS": "XK",
    "KWT": "KW", "KGZ": "KG", "LAO": "LA", "LVA": "LV", "LBN": "LB", "LSO": "LS", "LBR": "LR",
    "LBY": "LY", "LTU": "LT", "LUX": "LU", "MDG": "MG", "MWI": "MW", "MYS": "MY", "MLI": "ML",
    "MLT": "MT", "MRT": "MR", "MUS": "MU", "MEX": "MX", "MDA": "MD", "MNG": "MN", "MNE": "ME",
    "MAR": "MA", "MOZ": "MZ", "MMR": "MM", "NAM": "NA", "NPL": "NP", "NLD": "NL", "NCL": "NC",
    "NZL": "NZ", "NIC": "NI", "NER": "NE", "NGA": "NG", "MKD": "MK", "NOR": "NO", "OMN": "OM",
    "PAK": "PK", "PSE": "PS", "PAN": "PA", "PNG": "PG", "PRY": "PY", "PER": "PE", "PHL": "PH",
    "POL": "PL", "PRT": "PT", "PRI": "PR", "QAT": "QA", "ROU": "RO", "RUS": "RU", "RWA": "RW",
    "SAU": "SA", "SEN": "SN", "SRB": "RS", "SLE": "SL", "SGP": "SG", "SVK": "SK", "SVN": "SI",
    "SLB": "SB", "SOM": "SO", "ZAF": "ZA", "SSD": "SS", "ESP": "ES", "LKA": "LK", "SDN": "SD",
    "SUR": "SR", "SWE": "SE", "CHE": "CH", "SYR": "SY", "TWN": "TW", "TJK": "TJ", "TZA": "TZ",
    "THA": "TH", "TLS": "TL", "TGO": "TG", "TTO": "TT", "TUN": "TN", "TUR": "TR", "TKM": "TM",
    "UGA": "UG", "UKR": "UA", "ARE": "AE", "GBR": "GB", "USA": "US", "URY": "UY", "UZB": "UZ",
    "VUT": "VU", "VEN": "VE", "VNM": "VN", "ESH": "EH", "YEM": "YE", "ZMB": "ZM", "ZWE": "ZW",
}


def _opt_float(row: dict, key: str, digits: int | None = 1) -> float | None:
    raw = str(row.get(key, "") or "").strip()
    if not raw:
        return None
    try:
        v = float(raw)
        if math.isnan(v) or math.isinf(v):
            return None
        return round(v, digits) if digits is not None else v
    except Exception:
        return None


def fetch_world_profiles_owid(now_utc: datetime, prev_profiles: dict | None = None) -> tuple[dict | None, dict]:
    """
    7-day cached global country profiles + 10-year Energiewende trend from Ember / Our World in Data
    (owid-energy-data.csv, CC BY 4.0, zero API key required).
    """
    now_ts = int(now_utc.timestamp())
    if isinstance(prev_profiles, dict):
        prev_countries = prev_profiles.get("countries", {})
        age = now_ts - int(prev_profiles.get("generated_at_utc", 0))
        if isinstance(prev_countries, dict) and len(prev_countries) >= 170 and age < 604800:
            return prev_profiles, {
                "source_id": "owid_profiles",
                "status": "OK",
                "zones_updated": len(prev_countries),
                "message": f"{len(prev_countries)} Länderprofile im 7-Tage-Cache",
            }

    url = "https://raw.githubusercontent.com/owid/energy-data/master/owid-energy-data.csv"
    code, body = http_get(url, timeout=45)
    if code != 200 or not body:
        if isinstance(prev_profiles, dict) and prev_profiles.get("countries"):
            return prev_profiles, {
                "source_id": "owid_profiles",
                "status": "PARTIAL",
                "zones_updated": len(prev_profiles["countries"]),
                "message": f"OWID HTTP {code} (Cache behalten)",
            }
        return None, {"source_id": "owid_profiles", "status": "ERROR", "zones_updated": 0, "message": f"OWID HTTP {code}"}

    try:
        rows_by_cc: dict[str, list[tuple[int, dict]]] = {}
        reader = csv.DictReader(io.StringIO(body))
        for row in reader:
            iso3 = str(row.get("iso_code", "")).strip()
            cc = ISO3_TO_ISO2.get(iso3)
            if not cc:
                continue
            try:
                yr = int(float(row.get("year", 0)))
            except Exception:
                continue
            if yr < 2015:
                continue
            gen = _opt_float(row, "electricity_generation", 2)
            co2_g = _opt_float(row, "carbon_intensity_elec", 1)
            ren = _opt_float(row, "renewables_share_elec", 1)
            if gen is None and co2_g is None and ren is None:
                continue
            rows_by_cc.setdefault(cc, []).append((yr, row))

        countries_out: dict[str, dict] = {}
        for cc, entries in rows_by_cc.items():
            entries.sort(key=lambda item: item[0])
            # Pick latest year that has generation or mix shares
            latest_yr, latest_row = entries[-1]
            for yr, r in reversed(entries):
                if _opt_float(r, "electricity_generation", 2) is not None or _opt_float(r, "renewables_share_elec", 1) is not None:
                    latest_yr, latest_row = yr, r
                    break

            mix_map = {
                k: v for k, col in (
                    ("sol", "solar_share_elec"),
                    ("win", "wind_share_elec"),
                    ("hyd", "hydro_share_elec"),
                    ("nuc", "nuclear_share_elec"),
                    ("bio", "biofuel_share_elec"),
                    ("oth", "other_renewables_share_elec_exc_biofuel"),
                    ("gas", "gas_share_elec"),
                    ("coal", "coal_share_elec"),
                    ("oil", "oil_share_elec"),
                )
                if (v := _opt_float(latest_row, col, 1)) is not None and v >= 0.1
            }
            twh_map = {
                k: v for k, col in (
                    ("sol", "solar_electricity"),
                    ("win", "wind_electricity"),
                    ("hyd", "hydro_electricity"),
                    ("nuc", "nuclear_electricity"),
                    ("bio", "biofuel_electricity"),
                    ("oth", "other_renewable_exc_biofuel_electricity"),
                    ("gas", "gas_electricity"),
                    ("coal", "coal_electricity"),
                    ("oil", "oil_electricity"),
                )
                if (v := _opt_float(latest_row, col, 2)) is not None and v >= 0.01
            }

            trend = []
            for yr, r in entries[-10:]:
                r_ren = _opt_float(r, "renewables_share_elec", 1)
                r_fos = _opt_float(r, "fossil_share_elec", 1)
                r_co2 = _opt_float(r, "carbon_intensity_elec", 1)
                if r_ren is None and r_fos is None:
                    continue
                trend.append([yr, r_ren, r_fos, r_co2])

            pc = _opt_float(latest_row, "per_capita_electricity", 0)
            if pc is None:
                pc = _opt_float(latest_row, "electricity_demand_per_capita", 0)

            countries_out[cc] = {
                "yr": latest_yr,
                "gen": _opt_float(latest_row, "electricity_generation", 2),
                "dem": _opt_float(latest_row, "electricity_demand", 2),
                "imp": _opt_float(latest_row, "net_elec_imports", 2),
                "pc": int(pc) if pc is not None else None,
                "co2_mt": _opt_float(latest_row, "greenhouse_gas_emissions", 2),
                "co2_g": _opt_float(latest_row, "carbon_intensity_elec", 1),
                "ren": _opt_float(latest_row, "renewables_share_elec", 1),
                "cf": _opt_float(latest_row, "low_carbon_share_elec", 1),
                "fos": _opt_float(latest_row, "fossil_share_elec", 1),
                "mix": mix_map,
                "twh": twh_map,
                "trend": trend,
            }

        if not countries_out:
            return prev_profiles, {"source_id": "owid_profiles", "status": "ERROR", "zones_updated": 0, "message": "OWID Parse leer"}

        out = {
            "generated_at_utc": now_ts,
            "source": "Ember / Our World in Data (CC BY 4.0)",
            "countries": countries_out,
        }
        return out, {
            "source_id": "owid_profiles",
            "status": "OK",
            "zones_updated": len(countries_out),
            "message": f"{len(countries_out)} Länderprofile aktualisiert (Ember/OWID)",
        }
    except Exception as e:
        return prev_profiles, {"source_id": "owid_profiles", "status": "ERROR", "zones_updated": 0, "message": str(e)}


_EN_MONTHS = (None, "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")


def fetch_ireland_eirgrid(now_utc: datetime, prev_ie_detail: dict | None = None) -> tuple[dict | None, dict | None, dict]:
    """Fetches keyless live & 24h fuel mix for Ireland (EirGrid Smart Grid -> Energy-Charts IE fallback)."""
    d_from = now_utc - timedelta(hours=24)
    f_str = f"{d_from.day:02d}-{_EN_MONTHS[d_from.month]}-{d_from.year}+00:00"
    t_str = f"{now_utc.day:02d}-{_EN_MONTHS[now_utc.month]}-{now_utc.year}+23:59"
    url = f"https://www.smartgriddashboard.com/DashboardService.svc/data?area=fuelmix&region=ALL&datefrom={f_str}&dateto={t_str}"
    code, body = http_get(
        url,
        timeout=16,
        headers={
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
            "Referer": "https://www.smartgriddashboard.com/",
        },
    )
    if code == 200 and body:
        try:
            rows = json.loads(body.lstrip("\ufeff")).get("Rows", [])
            by_ts: dict[int, dict[str, float]] = {}
            ie_tz = ZoneInfo("Europe/Dublin")
            for r in rows:
                t_raw = str(r.get("EffectiveTime", "")).strip()
                fn = str(r.get("FieldName", "")).strip().upper()
                val = r.get("Value")
                if not t_raw or val is None:
                    continue
                try:
                    dt = datetime.strptime(t_raw[:19], "%d-%b-%Y %H:%M:%S").replace(tzinfo=ie_tz)
                    ts_s = int(dt.astimezone(timezone.utc).timestamp())
                except Exception:
                    try:
                        dt = datetime.strptime(t_raw[:16], "%d-%b-%Y %H:%M").replace(tzinfo=ie_tz)
                        ts_s = int(dt.astimezone(timezone.utc).timestamp())
                    except Exception:
                        continue
                mw = float(val)
                slot_g = by_ts.setdefault(ts_s, {})
                if "COAL" in fn:
                    slot_g["hard_coal"] = slot_g.get("hard_coal", 0.0) + max(0.0, mw)
                elif "GAS" in fn:
                    slot_g["gas"] = slot_g.get("gas", 0.0) + max(0.0, mw)
                elif "WIND" in fn or "RENEW" in fn:
                    slot_g["wind_onshore"] = slot_g.get("wind_onshore", 0.0) + max(0.0, mw)
                elif "SOLAR" in fn:
                    slot_g["solar"] = slot_g.get("solar", 0.0) + max(0.0, mw)
                elif "HYDRO" in fn:
                    slot_g["hydro"] = slot_g.get("hydro", 0.0) + max(0.0, mw)
                elif "NET_IMPORT" in fn:
                    slot_g["net_import"] = mw
                elif "OTHER" in fn or "PEAT" in fn or "OIL" in fn:
                    slot_g["oil"] = slot_g.get("oil", 0.0) + max(0.0, mw)

            slots = []
            latest_g: dict[str, float] = {}
            for ts_s in sorted(by_ts.keys())[-96:]:
                g = by_ts[ts_s]
                sl = _build_mw_slot(ts_s, g)
                if sl:
                    slots.append(sl)
                    latest_g = {kk: vv for kk, vv in g.items() if kk != "net_import"}
            metrics = compute_mix_metrics(latest_g)
            if metrics and slots:
                ie_snap = {
                    "zone_id": "IE",
                    "name_de": "Irland",
                    "country_code": "IE",
                    "region": "EUROPE",
                    "data_tier": "LIVE",
                    "updated_utc": int(now_utc.timestamp()),
                    **metrics,
                    "source": "EirGrid Smart Grid Dashboard",
                }
                ie_detail = {
                    "source": "EirGrid Smart Grid Dashboard",
                    "unit_is_percent": False,
                    "regions": [{
                        "id": "IE",
                        "name_de": "Irland (EirGrid)",
                        "updated_utc": slots[-1]["ts"],
                        **metrics,
                        "generation": slots,
                    }],
                }
                return ie_snap, ie_detail, {"source_id": "eirgrid_ie", "status": "OK", "zones_updated": 1, "message": f"Irland Live ({len(slots)} Slots)"}
        except Exception:
            pass

    # Fallback: Energy-Charts public_power?country=ie (CC BY 4.0) so IE always has 24h detail slots!
    s_iso = (now_utc - timedelta(days=1)).strftime("%Y-%m-%d")
    e_iso = (now_utc + timedelta(days=1)).strftime("%Y-%m-%d")
    ec_code, ec_body = http_get(f"https://api.energy-charts.info/public_power?country=ie&start={s_iso}&end={e_iso}", timeout=16)
    if ec_code == 200 and ec_body:
        try:
            gr = json.loads(ec_body)
            ts_arr = gr.get("unix_seconds", [])
            n = len(ts_arr)
            if n > 0:
                per_ts: list[dict[str, float]] = [{} for _ in range(n)]
                for pt in gr.get("production_types", []):
                    nm = str(pt.get("name", "")).lower()
                    vals = pt.get("data", [])
                    target = None
                    if "solar" in nm:
                        target = "solar"
                    elif "wind" in nm:
                        target = "wind_onshore"
                    elif "hydro" in nm and "pumped" not in nm:
                        target = "hydro"
                    elif "biomass" in nm:
                        target = "biomass"
                    elif "gas" in nm:
                        target = "gas"
                    elif "coal" in nm:
                        target = "hard_coal"
                    elif "oil" in nm:
                        target = "oil"
                    elif "load" == nm:
                        target = "load"
                    if not target:
                        continue
                    for i in range(min(n, len(vals))):
                        if vals[i] is not None:
                            per_ts[i][target] = per_ts[i].get(target, 0.0) + max(0.0, float(vals[i]))
                slots = []
                latest_g = {}
                for i in range(max(0, n - 96), n):
                    sl = _build_mw_slot(int(ts_arr[i]), per_ts[i])
                    if sl:
                        slots.append(sl)
                        latest_g = {kk: vv for kk, vv in per_ts[i].items() if kk != "load"}
                metrics = compute_mix_metrics(latest_g)
                if metrics and slots:
                    ie_snap = {
                        "zone_id": "IE",
                        "name_de": "Irland",
                        "country_code": "IE",
                        "region": "EUROPE",
                        "data_tier": "LIVE",
                        "updated_utc": int(now_utc.timestamp()),
                        **metrics,
                        "source": "Energy-Charts Mix (CC BY 4.0)",
                    }
                    ie_detail = {
                        "source": "Energy-Charts (Irland · CC BY 4.0)",
                        "unit_is_percent": False,
                        "regions": [{
                            "id": "IE",
                            "name_de": "Irland",
                            "updated_utc": slots[-1]["ts"],
                            **metrics,
                            "generation": slots,
                        }],
                    }
                    return ie_snap, ie_detail, {"source_id": "eirgrid_ie", "status": "OK", "zones_updated": 1, "message": f"Irland Energy-Charts ({len(slots)} Slots)"}
        except Exception:
            pass
    return None, prev_ie_detail, {"source_id": "eirgrid_ie", "status": "ERROR" if not prev_ie_detail else "PARTIAL", "zones_updated": 0, "message": f"EirGrid HTTP {code}"}


def fetch_spain_ree_fallback(now_utc: datetime) -> dict | None:
    """Keyless Spain generation mix fallback from REE Redeia Open Data when ENTSO-E skips ES."""
    s_iso = (now_utc - timedelta(days=2)).strftime("%Y-%m-%dT00:00")
    e_iso = now_utc.strftime("%Y-%m-%dT23:59")
    url = f"https://apidatos.ree.es/en/datos/generacion/estructura-generacion?start_date={urllib.parse.quote(s_iso)}&end_date={urllib.parse.quote(e_iso)}&time_trunc=day"
    code, body = http_get(url, timeout=16)
    if code != 200 or not body:
        return None
    try:
        gen_mw: dict[str, float] = {}
        for item in json.loads(body).get("included", []):
            title = str((item.get("attributes") or {}).get("title") or item.get("type") or "").lower()
            if "total generation" in title or "pumped" in title and "consumption" in title:
                continue
            vals = (item.get("attributes") or {}).get("values", [])
            if not vals:
                continue
            v = max(0.0, float(vals[-1].get("value") or 0.0))
            if v <= 0.1:
                continue
            if "solar" in title:
                gen_mw["solar"] = gen_mw.get("solar", 0.0) + v
            elif "wind" in title:
                gen_mw["wind_onshore"] = gen_mw.get("wind_onshore", 0.0) + v
            elif "hydro" in title:
                gen_mw["hydro"] = gen_mw.get("hydro", 0.0) + v
            elif "nuclear" in title:
                gen_mw["nuclear"] = gen_mw.get("nuclear", 0.0) + v
            elif "combined cycle" in title or "cogeneration" in title or "gas" in title:
                gen_mw["gas"] = gen_mw.get("gas", 0.0) + v
            elif "coal" in title:
                gen_mw["hard_coal"] = gen_mw.get("hard_coal", 0.0) + v
            elif "fuel" in title or "diesel" in title:
                gen_mw["oil"] = gen_mw.get("oil", 0.0) + v
            elif "renewable" in title or "waste" in title:
                gen_mw["biomass"] = gen_mw.get("biomass", 0.0) + v
        metrics = compute_mix_metrics(gen_mw)
        if not metrics:
            return None
        return {
            "zone_id": "ES",
            "name_de": "Spanien",
            "country_code": "ES",
            "region": "EUROPE",
            "data_tier": "LIVE",
            "updated_utc": int(now_utc.timestamp()),
            **metrics,
            "source": "REE Redeia Open Data",
        }
    except Exception:
        return None


def fetch_fingrid_fi(api_key: str, now_utc: datetime) -> tuple[dict | None, dict]:
    """Fetches 3-min Finnish live mix from Fingrid Open Data (CC BY 4.0)."""
    if not api_key:
        return None, {"source_id": "fingrid", "status": "SKIPPED", "zones_updated": 0, "message": "Kein Key"}
    hdrs = {"x-api-key": api_key}
    start_iso = (now_utc - timedelta(minutes=45)).strftime("%Y-%m-%dT%H:%M:%SZ")
    end_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    ds_map = {188: "nuclear", 181: "wind_onshore", 191: "hydro", 205: "biomass"}
    gen_mw: dict[str, float] = {}
    tot_prod = 0.0
    for dsid, key in list(ds_map.items()) + [(192, "_total")]:
        url = f"https://data.fingrid.fi/api/datasets/{dsid}/data?startTime={urllib.parse.quote(start_iso)}&endTime={urllib.parse.quote(end_iso)}&pageSize=3&sortBy=startTime&sortOrder=desc"
        code, body = http_get(url, timeout=12, headers=hdrs)
        if code != 200 or not body:
            continue
        try:
            rows = json.loads(body).get("data", [])
            if rows and rows[0].get("value") is not None:
                v = max(0.0, float(rows[0]["value"]))
                if key == "_total":
                    tot_prod = v
                else:
                    gen_mw[key] = v
        except Exception:
            pass
    known_sum = sum(gen_mw.values())
    if tot_prod > known_sum + 20.0:
        gen_mw["other"] = tot_prod - known_sum
    metrics = compute_mix_metrics(gen_mw)
    if not metrics:
        return None, {"source_id": "fingrid", "status": "ERROR", "zones_updated": 0, "message": "Keine FI-Daten"}
    snap = {
        "zone_id": "FI",
        "name_de": "Finnland",
        "country_code": "FI",
        "region": "EUROPE",
        "data_tier": "LIVE",
        "updated_utc": int(now_utc.timestamp()),
        **metrics,
        "source": "Fingrid Open Data (CC BY 4.0)",
    }
    return snap, {"source_id": "fingrid", "status": "OK", "zones_updated": 1, "message": "Finnland 3-Min Live"}


def fetch_rte_fr(client_id: str, client_secret: str, now_utc: datetime) -> tuple[dict | None, float | None, float | None, dict]:
    """Fetches official French live generation mix & nuclear availability via RTE API (Licence Ouverte 2.0)."""
    if not client_id or not client_secret:
        return None, None, None, {"source_id": "rte_fr", "status": "SKIPPED", "zones_updated": 0, "message": "Kein Key"}

    b64 = base64.b64encode(f"{client_id}:{client_secret}".encode("utf-8")).decode("ascii")
    t_code, t_body = http_post_form(
        "https://digital.iservices.rte-france.com/token/oauth/",
        {"grant_type": "client_credentials"},
        headers={"Authorization": f"Basic {b64}"},
    )
    if t_code != 200 or not t_body:
        return None, None, None, {"source_id": "rte_fr", "status": "ERROR", "zones_updated": 0, "message": f"Auth HTTP {t_code}"}
    try:
        tok = json.loads(t_body).get("access_token", "")
        if not tok:
            return None, None, None, {"source_id": "rte_fr", "status": "ERROR", "zones_updated": 0, "message": "Kein Token"}
        base_rte = "https://digital.iservices.rte-france.com/open_api/actual_generation/v1/actual_generations_per_production_type"
        code, body = http_get(base_rte, timeout=16, headers={"Authorization": f"Bearer {tok}"})
        if code != 200 or not body:
            paris = ZoneInfo("Europe/Paris")
            p_now = now_utc.astimezone(paris).replace(minute=0, second=0, microsecond=0)
            p_start = (p_now - timedelta(hours=6)).isoformat(timespec="seconds")
            p_end = (p_now + timedelta(hours=1)).isoformat(timespec="seconds")
            url = f"{base_rte}?start_date={urllib.parse.quote(p_start)}&end_date={urllib.parse.quote(p_end)}"
            code, body = http_get(url, timeout=16, headers={"Authorization": f"Bearer {tok}"})
        if code != 200 or not body:
            return None, None, None, {"source_id": "rte_fr", "status": "ERROR", "zones_updated": 0, "message": f"HTTP {code}"}
        gen_mw: dict[str, float] = {}
        for item in json.loads(body).get("actual_generations_per_production_type", []):
            pt = str(item.get("production_type", "")).upper()
            vals = [v.get("value") for v in item.get("values", []) if v.get("value") is not None]
            if not vals:
                continue
            mw = max(0.0, float(vals[-1]))
            if "NUCLEAR" in pt:
                gen_mw["nuclear"] = gen_mw.get("nuclear", 0.0) + mw
            elif "SOLAR" in pt:
                gen_mw["solar"] = gen_mw.get("solar", 0.0) + mw
            elif "WIND_OFFSHORE" in pt:
                gen_mw["wind_offshore"] = gen_mw.get("wind_offshore", 0.0) + mw
            elif "WIND" in pt:
                gen_mw["wind_onshore"] = gen_mw.get("wind_onshore", 0.0) + mw
            elif "HYDRAULIC" in pt or "HYDRO" in pt:
                gen_mw["hydro"] = gen_mw.get("hydro", 0.0) + mw
            elif "BIO" in pt:
                gen_mw["biomass"] = gen_mw.get("biomass", 0.0) + mw
            elif "GAS" in pt:
                gen_mw["gas"] = gen_mw.get("gas", 0.0) + mw
            elif "COAL" in pt:
                gen_mw["hard_coal"] = gen_mw.get("hard_coal", 0.0) + mw
            elif "OIL" in pt:
                gen_mw["oil"] = gen_mw.get("oil", 0.0) + mw
        metrics = compute_mix_metrics(gen_mw)
        if not metrics:
            return None, None, None, {"source_id": "rte_fr", "status": "ERROR", "zones_updated": 0, "message": "FR Mix leer"}
        fr_nuc = round(gen_mw.get("nuclear", 0.0), 1)
        fr_nuc_pct = round(min(100.0, (fr_nuc / 61370.0) * 100.0), 1) if fr_nuc > 0 else None
        snap = {
            "zone_id": "FR",
            "name_de": "Frankreich",
            "country_code": "FR",
            "region": "EUROPE",
            "data_tier": "LIVE",
            "updated_utc": int(now_utc.timestamp()),
            **metrics,
            "source": "RTE France éCO2mix (Licence Ouverte 2.0)",
        }
        return snap, fr_nuc, fr_nuc_pct, {"source_id": "rte_fr", "status": "OK", "zones_updated": 1, "message": f"FR Live · AKW {fr_nuc_pct or '--'} %"}
    except Exception as e:
        return None, None, None, {"source_id": "rte_fr", "status": "ERROR", "zones_updated": 0, "message": str(e)}


def fetch_energinet_dk_and_elia_be(now_utc: datetime) -> tuple[dict[str, float], float | None, float | None]:
    """Fetches 5-min DK1/DK2 CO2 from Energi Data Service & latest BE imbalance price from Elia Open Data."""
    dk_co2: dict[str, float] = {}
    code, body = http_get("https://api.energidataservice.dk/dataset/CO2Emis?limit=8&sort=Minutes5UTC%20DESC", timeout=12)
    if code == 200 and body:
        try:
            for r in json.loads(body).get("records", []):
                area = str(r.get("PriceArea", "")).upper()
                val = r.get("CO2Emission")
                if area in ("DK1", "DK2") and area not in dk_co2 and val is not None:
                    dk_co2[area] = round(float(val), 1)
        except Exception:
            pass

    be_imb_price = None
    be_sys_imb = None
    ec, eb = http_get("https://opendata.elia.be/api/explore/v2.1/catalog/datasets/ods134/records?order_by=datetime%20DESC&limit=1", timeout=12)
    if ec == 200 and eb:
        try:
            res = json.loads(eb).get("results", [])
            if res:
                if res[0].get("imbalanceprice") is not None:
                    be_imb_price = round(float(res[0]["imbalanceprice"]), 2)
                if res[0].get("systemimbalance") is not None:
                    be_sys_imb = round(float(res[0]["systemimbalance"]), 1)
        except Exception:
            pass
    return dk_co2, be_imb_price, be_sys_imb


def fetch_de_forecast_deviation(de_detail: dict | None, prev_events: dict | None) -> tuple[float | None, float | None, int]:
    """
    Compares latest actual German Wind & Solar generation against Energy-Charts day-ahead forecasts.
    Returns (wind_dev_mw, solar_dev_mw, ts_utc). Positive = more infeed than forecasted.
    """
    prev_w = (prev_events or {}).get("forecast_dev_wind_mw") if isinstance(prev_events, dict) else None
    prev_s = (prev_events or {}).get("forecast_dev_solar_mw") if isinstance(prev_events, dict) else None
    prev_ts = int((prev_events or {}).get("forecast_dev_ts", 0) or 0) if isinstance(prev_events, dict) else 0
    gen = (de_detail or {}).get("generation", []) if isinstance(de_detail, dict) else []
    if not gen:
        return prev_w, prev_s, prev_ts

    # Find latest actual slot whose timestamp is <= generated_at (or last slot with load > 0)
    gen_ts = int((de_detail or {}).get("generated_at_utc", 0) or time.time())
    cur_slot = None
    for s in reversed(gen):
        if int(s.get("ts", 0)) <= gen_ts and float(s.get("lo", 0) or 0) > 100.0:
            cur_slot = s
            break
    if cur_slot is None:
        return prev_w, prev_s, prev_ts

    act_ts = int(cur_slot["ts"])
    act_wind = float(cur_slot.get("wo", 0) or 0) + float(cur_slot.get("wf", 0) or 0)
    act_solar = float(cur_slot.get("so", 0) or 0)

    def _fc_at(prod_type: str, act_ref: float) -> float | None:
        c, b = http_get(
            f"https://api.energy-charts.info/public_power_forecast?country=de&production_type={prod_type}",
            timeout=12,
        )
        if c != 200 or not b:
            return None
        try:
            rj = json.loads(b)
            ts_arr = rj.get("unix_seconds", [])
            vals = rj.get("forecast_values", [])
            non_null = [abs(float(x)) for x in vals if x is not None]
            scale = 1000.0 if (non_null and max(non_null) < 120.0 and act_ref > 500.0) else 1.0
            best_dt = 10**9
            best_v = None
            for t_val, f_val in zip(ts_arr, vals):
                if f_val is None:
                    continue
                dt = abs(int(t_val) - act_ts)
                if dt < best_dt and dt <= 7200:
                    best_dt = dt
                    best_v = float(f_val) * scale
            return best_v
        except Exception:
            return None

    fc_won = _fc_at("wind_onshore", act_wind)
    time.sleep(0.35)
    fc_woff = _fc_at("wind_offshore", act_wind)
    time.sleep(0.35)
    fc_sol = _fc_at("solar", act_solar)

    if (fc_won is not None and fc_woff is not None):
        cand = round(act_wind - (fc_won + fc_woff), 0)
        wind_dev = cand if abs(cand) <= 25000.0 else prev_w
    else:
        wind_dev = prev_w
    solar_dev = round(act_solar - fc_sol, 0) if fc_sol is not None else prev_s
    return wind_dev, solar_dev, act_ts


def fetch_grid_events(
    now_utc: datetime,
    prev_events: dict | None,
    entsoe_key: str,
    ntp_id: str,
    ntp_secret: str,
    fr_nuc_mw: float | None,
    fr_nuc_pct: float | None,
    be_imb_price: float | None,
    be_sys_imb: float | None,
    fc_dev: tuple[float | None, float | None, int] = (None, None, 0),
) -> tuple[dict | None, dict]:
    """
    2h cached Grid-Nerd events bundle: ENTSO-E A77/A80 plant unavailabilities (DE-LU & FR),
    compact Netztransparenz daily aggregate (reBAP/Redispatch), Elia BE imbalance, RTE FR nuclear & DE forecast deviations.
    """
    now_ts = int(now_utc.timestamp())
    fc_wind_dev, fc_sol_dev, fc_dev_ts = fc_dev

    if (
        isinstance(prev_events, dict)
        and (now_ts - int(prev_events.get("generated_at_utc", 0)) < 7200)
        and (prev_events.get("outages") or prev_events.get("fr_nuclear_avail_pct") is not None)
    ):
        # Always freshen live Elia/RTE/Forecast deviation numbers even during 2h outage cache
        out = dict(prev_events)
        if fr_nuc_mw is not None:
            out["fr_nuclear_mw"] = fr_nuc_mw
        if fr_nuc_pct is not None:
            out["fr_nuclear_avail_pct"] = fr_nuc_pct
        if be_imb_price is not None:
            out["be_imbalance_eur_mwh"] = be_imb_price
        if be_sys_imb is not None:
            out["be_system_imbalance_mw"] = be_sys_imb
        out["forecast_dev_wind_mw"] = fc_wind_dev
        out["forecast_dev_solar_mw"] = fc_sol_dev
        out["forecast_dev_ts"] = fc_dev_ts
        return out, {"source_id": "grid_events", "status": "OK", "zones_updated": len(out.get("outages", [])), "message": "Kraftwerks- & Netz-Cache aktiv"}

    outages: list[dict] = []
    de_offline_mw = 0.0
    fr_offline_mw = 0.0
    if entsoe_key:
        p_start = (now_utc - timedelta(hours=2)).strftime("%Y%m%d%H00")
        p_end = (now_utc + timedelta(days=2)).strftime("%Y%m%d%H00")
        for doc_type in ("A80", "A77"):
            for country_lbl, eic in (("Deutschland", "10Y1001A1001A82H"), ("Frankreich", "10YFR-RTE------C")):
                url = (
                    f"https://web-api.tp.entsoe.eu/api?securityToken={urllib.parse.quote(entsoe_key)}"
                    f"&documentType={doc_type}&biddingZone_Domain={eic}&periodStart={p_start}&periodEnd={p_end}"
                )
                code, raw_bytes = http_get_bytes(url, timeout=18)
                if code != 200 or not raw_bytes:
                    continue
                xml_docs: list[str] = []
                if raw_bytes.startswith(b"PK"):
                    try:
                        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
                            for fname in zf.namelist():
                                if fname.lower().endswith(".xml"):
                                    xml_docs.append(zf.read(fname).decode("utf-8", errors="replace"))
                    except Exception:
                        pass
                else:
                    xml_docs.append(raw_bytes.decode("utf-8", errors="replace"))

                for xml_body in xml_docs:
                    try:
                        root = ET.fromstring(xml_body)
                        for ts in root.iter():
                            if not ts.tag.endswith("TimeSeries"):
                                continue
                            unit_name = ""
                            fuel_psr = ""
                            nom_p = 0.0
                            avail_p = 0.0
                            end_iso = ""
                            for ch in ts.iter():
                                t = ch.tag.split("}")[-1]
                                if t in ("production_RegisteredResource.name", "resource_Name") and ch.text:
                                    unit_name = ch.text.strip()
                                elif t == "psrType" and ch.text:
                                    fuel_psr = ch.text.strip()
                                elif t in ("production_RegisteredResource.pSRType.powerSystemResources.nominalP", "nominalP") and ch.text:
                                    nom_p = max(nom_p, float(ch.text))
                                elif t == "quantity" and ch.text:
                                    avail_p = max(avail_p, float(ch.text))
                                elif t == "end" and ch.text:
                                    end_iso = ch.text.strip()
                            unavail = max(0.0, nom_p - avail_p)
                            if unavail >= 120.0:
                                if country_lbl == "Deutschland":
                                    de_offline_mw += unavail
                                else:
                                    fr_offline_mw += unavail
                                fuel_de = {
                                    "B02": "Braunkohle", "B04": "Erdgas", "B05": "Steinkohle",
                                    "B14": "Kernkraft", "B10": "Pumpspeicher", "B18": "Wind Offshore",
                                }.get(fuel_psr, "Großkraftwerk")
                                outages.append({
                                    "country": country_lbl,
                                    "unit": unit_name or f"{fuel_de} ({country_lbl})",
                                    "fuel": fuel_de,
                                    "mw": round(unavail, 0),
                                    "end_iso": end_iso[:16].replace("T", " "),
                                })
                    except Exception:
                        pass
                time.sleep(0.18)

    outages.sort(key=lambda x: x["mw"], reverse=True)
    # Deduplicate same unit names
    seen_units: set[str] = set()
    uniq_outages = []
    for o in outages:
        k = f"{o['country']}:{o['unit']}"
        if k not in seen_units:
            seen_units.add(k)
            uniq_outages.append(o)

    # Compact Netztransparenz daily KPI aggregate (no raw bulk mirror!)
    rebap_eur_mwh = None
    rebap_ts = ""
    redispatch_mw_note = ""
    if ntp_id and ntp_secret:
        tc, tb = http_post_form(
            "https://identity.netztransparenz.de/users/connect/token",
            {"grant_type": "client_credentials", "client_id": ntp_id, "client_secret": ntp_secret},
        )
        if tc == 200 and tb:
            try:
                ntp_tok = json.loads(tb).get("access_token", "")
                if ntp_tok:
                    d_from = (now_utc - timedelta(days=2)).strftime("%Y-%m-%dT00:00:00Z")
                    d_to = now_utc.strftime("%Y-%m-%dT23:59:59Z")
                    for ep in (
                        f"https://ds.netztransparenz.de/api/v1/data/NrvSaldo/reBAP/Schaetzer/{urllib.parse.quote(d_from)}/{urllib.parse.quote(d_to)}",
                        f"https://ds.netztransparenz.de/api/v1/data/NrvSaldo/reBAP/Qualitaetsgesichert/{urllib.parse.quote(d_from)}/{urllib.parse.quote(d_to)}",
                        f"https://ds.netztransparenz.de/api/v1/data/NrvSaldo/NrvSaldo/{urllib.parse.quote(d_from)}/{urllib.parse.quote(d_to)}",
                    ):
                        rc, rb = http_get(ep, timeout=14, headers={"Authorization": f"Bearer {ntp_tok}"})
                        if rc == 200 and rb:
                            lines = [ln.strip() for ln in rb.splitlines() if ln.strip() and ";" in ln]
                            for ln in reversed(lines[1:]):
                                parts = ln.split(";")
                                if len(parts) >= 4:
                                    val_s = parts[-1].replace(",", ".").strip()
                                    try:
                                        rebap_eur_mwh = round(float(val_s), 2)
                                        rebap_ts = f"{parts[0]} {parts[1]}" if len(parts) > 2 else parts[0]
                                        break
                                    except Exception:
                                        pass
                        if rebap_eur_mwh is not None:
                            break
            except Exception:
                pass

    events_out = {
        "generated_at_utc": now_ts,
        "de_offline_mw": round(de_offline_mw, 0),
        "fr_offline_mw": round(fr_offline_mw, 0),
        "fr_nuclear_mw": fr_nuc_mw,
        "fr_nuclear_avail_pct": fr_nuc_pct,
        "be_imbalance_eur_mwh": be_imb_price,
        "be_system_imbalance_mw": be_sys_imb,
        "rebap_eur_mwh": rebap_eur_mwh,
        "rebap_ts": rebap_ts,
        "redispatch_note": redispatch_mw_note,
        "forecast_dev_wind_mw": fc_wind_dev,
        "forecast_dev_solar_mw": fc_sol_dev,
        "forecast_dev_ts": fc_dev_ts,
        "outages": uniq_outages[:10],
    }
    return events_out, {
        "source_id": "grid_events",
        "status": "OK",
        "zones_updated": len(events_out["outages"]),
        "message": f"{len(events_out['outages'])} Kraftwerksausfälle · AKW FR {fr_nuc_pct or '--'} %",
    }


def _norm_kreis_key(raw: str) -> str:
    """Normalizes BNetzA 'Kreis/kreisfreie Stadt' and germany_districts.json names into matching keys."""
    s = (raw or "").strip().lower()
    is_city = any(tok in s for tok in ("kreisfreie stadt", "stadtkreis", "städte", " city", "stadtverband"))
    for pfx in ("kreisfreie stadt ", "stadtkreis ", "landkreis ", "städteregion ", "regionalverband "):
        if s.startswith(pfx):
            s = s[len(pfx):]
    if s.startswith("kreis ") and "bergstraße" not in s:
        s = s[6:]
    s = re.sub(r"\([^)]*\)", " ", s)
    s = s.replace("städte", "").replace(" city", "")
    for a, b in (("ä", "ae"), ("ö", "oe"), ("ü", "ue"), ("ß", "ss")):
        s = s.replace(a, b)
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    return f"{s}_stadt" if is_city and s else s


def fetch_de_charging_plz(now_utc: datetime, prev_charging: dict | None) -> tuple[dict | None, dict]:
    """
    7-day TTL aggregator of official Bundesnetzagentur Ladesäulenregister (DL-DE-BY-2.0)
    by 5-digit PLZ AND by Landkreis/kreisfreie Stadt (schema_version=2 fixes AC vs DC type check).
    """
    now_ts = int(now_utc.timestamp())
    if (
        isinstance(prev_charging, dict)
        and prev_charging.get("schema_version") == 2
        and prev_charging.get("zips")
        and prev_charging.get("districts")
    ):
        if now_ts - int(prev_charging.get("generated_at_utc", 0)) < 604800:  # 7 days
            return prev_charging, {
                "source_id": "charging_plz",
                "status": "OK",
                "zones_updated": len(prev_charging["zips"]),
                "message": "BNetzA Ladesäulen-Index (PLZ & Kreise, 7-Tage-Cache)",
            }
    try:
        sc, sb = http_get("https://www.bundesnetzagentur.de/DE/Fachthemen/ElektrizitaetundGas/E-Mobilitaet/start.html", timeout=14)
        if sc != 200 or not sb:
            raise RuntimeError(f"HTTP {sc}")
        m = re.search(r"https://[^\s\"'<>]*Ladesaeulenregister_BNetzA_[^\s\"'<>]*\.csv", sb)
        if not m:
            raise RuntimeError("Kein CSV-Link gefunden")
        csv_url = m.group(0)
        cc, cb = http_get(csv_url, timeout=45)
        if cc != 200 or not cb:
            raise RuntimeError(f"CSV HTTP {cc}")

        lines = cb.splitlines()
        hdr_idx = None
        for idx, ln in enumerate(lines[:30]):
            if "Ladeeinrichtungs-ID" in ln and "Postleitzahl" in ln:
                hdr_idx = idx
                break
        if hdr_idx is None:
            raise RuntimeError("CSV-Header nicht gefunden")

        reader = csv.reader(io.StringIO("\n".join(lines[hdr_idx:])), delimiter=";")
        headers = [h.strip() for h in next(reader)]
        col_op = headers.index("Betreiber") if "Betreiber" in headers else 1
        col_status = headers.index("Status") if "Status" in headers else 3
        col_type = headers.index("Art der Ladeeinrichtung") if "Art der Ladeeinrichtung" in headers else 4
        col_pts = headers.index("Anzahl Ladepunkte") if "Anzahl Ladepunkte" in headers else 5
        col_kw = headers.index("Nennleistung Ladeeinrichtung [kW]") if "Nennleistung Ladeeinrichtung [kW]" in headers else 6
        col_zip = headers.index("Postleitzahl") if "Postleitzahl" in headers else 11
        col_city = headers.index("Ort") if "Ort" in headers else 12
        col_kreis = next((i for i, h in enumerate(headers) if "Kreis" in h), 13)

        agg: dict[str, list] = {}
        ops: dict[str, Counter] = {}
        city_counts: dict[str, Counter] = {}
        d_agg: dict[str, list] = {}
        d_ops: dict[str, Counter] = {}
        d_zips: dict[str, set[str]] = {}

        for row in reader:
            if len(row) <= max(col_op, col_status, col_type, col_pts, col_kw, col_zip, col_city, col_kreis):
                continue
            status = row[col_status].strip().lower()
            if status and "betrieb" not in status:
                continue
            plz = re.sub(r"\D", "", row[col_zip]).zfill(5)
            if len(plz) != 5 or plz == "00000":
                continue
            try:
                pts = max(1, int(float(row[col_pts].replace(",", ".") or 1)))
            except Exception:
                pts = 1
            try:
                kw = float(row[col_kw].replace(",", ".") or 0.0)
            except Exception:
                kw = 0.0
            # Strictly trust official BNetzA type ("Schnellladeeinrichtung" vs "Normalladeeinrichtung")!
            # Using sum-kW >= 44 wrongly tagged twin 2x22kW AC stations as DC!
            is_dc = "schnell" in row[col_type].lower()
            op = row[col_op].strip()[:28]
            city = row[col_city].strip()[:26]
            kreis_key = _norm_kreis_key(row[col_kreis])

            st = agg.setdefault(plz, [0, 0, 0, 0, 0])
            st[0] += 1
            st[1] += pts
            if is_dc:
                st[3] += pts
            else:
                st[2] += pts
            st[4] = max(st[4], int(round(kw)))
            if op:
                ops.setdefault(plz, Counter())[op] += 1
            if city:
                city_counts.setdefault(plz, Counter())[city] += 1

            if kreis_key:
                dst = d_agg.setdefault(kreis_key, [0, 0, 0, 0, 0])
                dst[0] += 1
                dst[1] += pts
                if is_dc:
                    dst[3] += pts
                else:
                    dst[2] += pts
                dst[4] = max(dst[4], int(round(kw)))
                if op:
                    d_ops.setdefault(kreis_key, Counter())[op] += 1
                d_zips.setdefault(kreis_key, set()).add(plz)

        zips_out = {}
        for plz, st in agg.items():
            top_op = ops[plz].most_common(1)[0][0] if plz in ops and ops[plz] else ""
            top_city = city_counts[plz].most_common(1)[0][0] if plz in city_counts and city_counts[plz] else ""
            zips_out[plz] = [st[0], st[1], st[2], st[3], st[4], top_op, top_city]

        districts_out = {}
        for kk, st in d_agg.items():
            top_op = d_ops[kk].most_common(1)[0][0] if kk in d_ops and d_ops[kk] else ""
            districts_out[kk] = [st[0], st[1], st[2], st[3], st[4], top_op]

        district_zips_out = {}
        for kk, pset in d_zips.items():
            ordered = sorted(pset, key=lambda z: agg[z][1], reverse=True)
            district_zips_out[kk] = [f"{z}:{zips_out[z][6]}" for z in ordered]

        out = {
            "schema_version": 2,
            "generated_at_utc": now_ts,
            "source": "Bundesnetzagentur Ladesäulenregister (DL-DE-BY-2.0)",
            "zips": zips_out,
            "districts": districts_out,
            "district_zips": district_zips_out,
        }
        return out, {
            "source_id": "charging_plz",
            "status": "OK",
            "zones_updated": len(zips_out),
            "message": f"{len(zips_out)} PLZs & {len(districts_out)} Kreise im Ladesäulen-Index",
        }
    except Exception as e:
        return prev_charging, {
            "source_id": "charging_plz",
            "status": "OK" if prev_charging else "ERROR",
            "zones_updated": len((prev_charging or {}).get("zips", {})),
            "message": f"Ladesäulen fallback: {e}",
        }


def decrypt_prev_enc_files(feed_key_hex: str) -> None:
    if not feed_key_hex or not PREV_DIR.exists():
        return
    try:
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM
        aes = AESGCM(bytes.fromhex(feed_key_hex))
        for p in PREV_DIR.glob("*.enc"):
            try:
                raw = base64.b64decode(p.read_text(encoding="utf-8").strip())
                if len(raw) < 28:
                    continue
                pt = aes.decrypt(raw[:12], raw[12:], None)
                (PREV_DIR / f"{p.stem}.json").write_bytes(pt)
            except Exception:
                pass
    except Exception:
        pass


def fetch_fx_eur(now_utc: datetime, prev_snapshot: dict | None) -> dict:
    """Fetches 1x daily ECB reference FX rates EUR -> AUD, NZD, CAD, GBP via Frankfurter.dev."""
    now_ts = int(now_utc.timestamp())
    prev_fx = (prev_snapshot or {}).get("meta", {}).get("fx_eur") if isinstance(prev_snapshot, dict) else None
    if (
        isinstance(prev_fx, dict)
        and (now_ts - int(prev_fx.get("updated_utc", 0))) < 64800
        and isinstance(prev_fx.get("rates"), dict)
        and all(k in prev_fx["rates"] for k in ("AUD", "NZD", "CAD", "GBP"))
    ):
        return prev_fx
    code, body = http_get("https://api.frankfurter.dev/v1/latest?from=EUR&to=AUD,NZD,CAD,GBP", timeout=12)
    if code == 200 and body:
        try:
            d = json.loads(body)
            rates = d.get("rates", {})
            if all(k in rates for k in ("AUD", "NZD", "CAD", "GBP")):
                return {
                    "base": "EUR",
                    "date": str(d.get("date", now_utc.strftime("%Y-%m-%d"))),
                    "updated_utc": now_ts,
                    "rates": {
                        "AUD": round(float(rates["AUD"]), 4),
                        "NZD": round(float(rates["NZD"]), 4),
                        "CAD": round(float(rates["CAD"]), 4),
                        "GBP": round(float(rates["GBP"]), 4),
                    },
                }
        except Exception:
            pass
    if isinstance(prev_fx, dict) and prev_fx.get("rates"):
        r_copy = dict(prev_fx["rates"])
        r_copy.setdefault("GBP", 0.84)
        return {**prev_fx, "rates": r_copy}
    return {
        "base": "EUR",
        "date": "fallback",
        "updated_utc": now_ts,
        "rates": {"AUD": 1.67, "NZD": 2.00, "CAD": 1.54, "GBP": 0.84},
    }


def _slot_summary_metrics(sl: dict) -> dict | None:
    g_map = {
        "solar": float(sl.get("sol") or 0.0),
        "wind_onshore": float(sl.get("won") or 0.0),
        "wind_offshore": float(sl.get("wof") or 0.0),
        "hydro": float(sl.get("hyd") or 0.0),
        "biomass": float(sl.get("bio") or 0.0),
        "nuclear": float(sl.get("nuc") or 0.0),
        "gas": float(sl.get("gas") or 0.0),
        "hard_coal": float(sl.get("hc") or 0.0),
        "lignite": float(sl.get("lig") or 0.0),
        "oil": float(sl.get("oil") or 0.0),
        "other": float(sl.get("oth") or 0.0),
    }
    return compute_mix_metrics(g_map) or None


def update_global_history(
    now_utc: datetime,
    us_detail: dict | None,
    global_countries: dict[str, dict],
    de_detail: dict | None,
    prev_history: dict | None,
) -> dict:
    """
    Maintains a rolling archive for US, AU, CA, BR, AR, NZ, TW, UK (+ DE-LU 7d immediate buffer):
      - hourly_days: latest 7 UTC days of hourly GenerationSlots (Origin-Chart + CO2 Zeitreise)
      - daily_summary: latest 365 UTC days (1 full year!) of daily average CO2, renewable % & dominant fuel
      - de_lu_prices_7d: rolling 7-day DE-LU spot prices [[ts, eur_mwh]] for instant phone Time-Travel
    """
    prev_countries = (prev_history or {}).get("countries", {}) if isinstance(prev_history, dict) else {}
    out_countries: dict[str, dict] = {}

    sources: list[tuple[str, list[dict]]] = []
    if isinstance(us_detail, dict) and us_detail.get("regions"):
        us_reg = next((r for r in us_detail["regions"] if r.get("id") == "US48"), us_detail["regions"][0])
        sources.append(("US", list(us_reg.get("generation", []))))

    pref_reg = {"AU": "NEM", "CA": "CA-ON", "BR": "SIN", "AR": "AR", "NZ": "NZ", "TW": "TW", "UK": "UK"}
    for cc in ("AU", "CA", "BR", "AR", "NZ", "TW", "UK"):
        c_entry = global_countries.get(cc)
        if not isinstance(c_entry, dict) or not c_entry.get("regions"):
            continue
        target_id = pref_reg.get(cc, "")
        reg = next((r for r in c_entry["regions"] if r.get("id") == target_id), c_entry["regions"][0])
        sources.append((cc, list(reg.get("generation", []))))

    # Also archive hourly-aligned DE-LU generation for instant 7-day mobile Zeitreise without Energy-Charts calls
    if isinstance(de_detail, dict) and de_detail.get("generation"):
        de_hourly: dict[int, dict] = {}
        for g in de_detail["generation"]:
            if isinstance(g, dict) and "ts" in g:
                ts_hr = (int(g["ts"]) // 3600) * 3600
                if ts_hr not in de_hourly or int(g["ts"]) == ts_hr:
                    de_hourly[ts_hr] = {**g, "ts": ts_hr}
        if de_hourly:
            sources.append(("DE-LU", [de_hourly[t] for t in sorted(de_hourly.keys())]))

    all_ccs = set(prev_countries.keys()) | {cc for cc, _ in sources}
    latest_by_cc = {cc: slots for cc, slots in sources}

    for cc in sorted(all_ccs):
        prev_cc = prev_countries.get(cc, {}) if isinstance(prev_countries.get(cc), dict) else {}
        hourly_days: dict[str, list[dict]] = {}
        raw_hd = prev_cc.get("hourly_days", {})
        if isinstance(raw_hd, dict):
            for d_str, s_list in raw_hd.items():
                if isinstance(s_list, list):
                    hourly_days[d_str] = list(s_list)

        daily_map: dict[str, dict] = {}
        for ds in prev_cc.get("daily_summary", []):
            if isinstance(ds, dict) and ds.get("date"):
                daily_map[str(ds["date"])] = dict(ds)

        new_slots = latest_by_cc.get(cc, [])
        touched_days: set[str] = set()
        for sl in new_slots:
            if not isinstance(sl, dict) or "ts" not in sl:
                continue
            ts_s = int(sl["ts"])
            day_str = datetime.fromtimestamp(ts_s, tz=timezone.utc).strftime("%Y-%m-%d")
            day_list = hourly_days.setdefault(day_str, [])
            day_by_ts = {int(x["ts"]): x for x in day_list if isinstance(x, dict) and "ts" in x}
            day_by_ts[ts_s] = sl
            hourly_days[day_str] = [day_by_ts[t] for t in sorted(day_by_ts.keys())]
            touched_days.add(day_str)

        for d_str in touched_days:
            d_slots = hourly_days.get(d_str, [])
            co2_l, co2_d, ren_l, dom_l = [], [], [], []
            for sl in d_slots:
                m = _slot_summary_metrics(sl)
                if not m:
                    continue
                co2_l.append(m["co2_lifecycle"])
                co2_d.append(m["co2_direct"])
                ren_val = sl.get("ren") if sl.get("ren") is not None else m["ren_pct"]
                ren_l.append(float(ren_val))
                if m.get("dominant_source"):
                    dom_l.append(m["dominant_source"])
            if co2_l:
                dom = Counter(dom_l).most_common(1)[0][0] if dom_l else None
                daily_map[d_str] = {
                    "date": d_str,
                    "avg_co2_life": round(sum(co2_l) / len(co2_l), 1),
                    "avg_co2_direct": round(sum(co2_d) / len(co2_d), 1),
                    "avg_ren_pct": round(sum(ren_l) / len(ren_l), 1),
                    "dominant": dom,
                    "hours": len(d_slots),
                }

        kept_day_keys = sorted(hourly_days.keys())[-7:]
        trimmed_hourly = {k: hourly_days[k] for k in kept_day_keys}
        kept_summary = [daily_map[k] for k in sorted(daily_map.keys())[-365:]]
        if trimmed_hourly or kept_summary:
            out_countries[cc] = {
                "hourly_days": trimmed_hourly,
                "daily_summary": kept_summary,
            }

    # Merge rolling 7-day DE-LU spot prices (hourly-aligned for compactness ~40 KB, covers full 7d buffer)
    now_ts = int(now_utc.timestamp())
    cutoff_7d = now_ts - 7 * 86400
    de_p_map: dict[int, float] = {}
    if isinstance(prev_history, dict):
        for pair in prev_history.get("de_lu_prices_7d", []):
            if isinstance(pair, list) and len(pair) >= 2 and int(pair[0]) >= cutoff_7d:
                de_p_map[int(pair[0])] = float(pair[1])
    if isinstance(de_detail, dict):
        for p in de_detail.get("prices", []):
            if isinstance(p, dict) and "ts" in p and "spot" in p and int(p["ts"]) >= cutoff_7d:
                de_p_map[int(p["ts"])] = round(float(p["spot"]), 2)
    de_prices_7d = [[t, de_p_map[t]] for t in sorted(de_p_map.keys())]

    return {
        "generated_at_utc": now_ts,
        "countries": out_countries,
        "de_lu_prices_7d": de_prices_7d,
    }


def publish_encrypted_pages(feed_key_hex: str, feed_slug: str) -> None:
    pages_dir = Path("pages")
    pages_dir.mkdir(parents=True, exist_ok=True)
    # Empty noindex index.html & robots.txt at root so scanners find nothing
    (pages_dir / "index.html").write_text(
        "<!doctype html><html><head><meta charset=\"utf-8\"><meta name=\"robots\" content=\"noindex,nofollow\"></head><body></body></html>\n",
        encoding="utf-8",
    )
    (pages_dir / "robots.txt").write_text("User-agent: *\nDisallow: /\n", encoding="utf-8")

    if not feed_key_hex or not feed_slug:
        return
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    aes = AESGCM(bytes.fromhex(feed_key_hex))
    slug_dir = pages_dir / feed_slug
    slug_dir.mkdir(parents=True, exist_ok=True)
    for jf in OUT_DIR.glob("*.json"):
        iv = os.urandom(12)
        ct = aes.encrypt(iv, jf.read_bytes(), None)
        b64 = base64.b64encode(iv + ct).decode("ascii")
        (slug_dir / f"{jf.stem}.enc").write_text(b64, encoding="utf-8")


def main():
    feed_key_hex = os.environ.get("REGRID_FEED_KEY", "").strip()
    feed_slug = os.environ.get("REGRID_FEED_SLUG", "").strip()
    if "--decrypt-prev" in sys.argv:
        decrypt_prev_enc_files(feed_key_hex)
        return

    now_utc = datetime.now(timezone.utc)
    entsoe_key = os.environ.get("ENTSOE_API_KEY", "").strip()
    eia_key = os.environ.get("EIA_API_KEY", "").strip()
    gie_key = os.environ.get("GIE_AGSI_API_KEY", "").strip()
    ntp_id = os.environ.get("NETZTRANSPARENZ_CLIENT_ID", "").strip()
    ntp_secret = os.environ.get("NETZTRANSPARENZ_CLIENT_SECRET", "").strip()
    fingrid_key = os.environ.get("FINGRID_API_KEY", "").strip()
    rte_gen_id = os.environ.get("RTE_GEN_CLIENT_ID", "").strip()
    rte_gen_secret = os.environ.get("RTE_GEN_CLIENT_SECRET", "").strip()
    oe_key = os.environ.get("OPENELECTRICITY_API_KEY", "").strip()

    prev_snapshot = load_prev_json("world_snapshot.json")
    prev_prices = load_prev_json("eu_prices_cache.json")
    prev_trade = load_prev_json("trade_balance_de.json")
    prev_gsi = load_prev_json("germany_gsi_map.json")
    prev_exp = load_prev_json("expansion_and_gas.json")
    prev_events = load_prev_json("grid_events.json")
    prev_charging = load_prev_json("de_charging_plz.json")
    prev_us_detail = load_prev_json("us_detail.json")
    prev_de_detail = load_prev_json("de_lu_detail.json")
    prev_global_details = load_prev_json("global_details.json") or {}
    prev_countries = prev_global_details.get("countries", {}) if isinstance(prev_global_details, dict) else {}
    prev_profiles = load_prev_json("world_profiles.json")
    prev_global_history = load_prev_json("global_history.json")

    all_zones: list[dict] = []
    source_health: list[dict] = []

    # Parallelize completely independent external API providers (~3x faster pipeline!)
    with ThreadPoolExecutor(max_workers=10) as pool:
        f_eu = pool.submit(fetch_entsoe_europe, entsoe_key, now_utc)
        f_uk = pool.submit(fetch_uk_neso, now_utc, prev_countries.get("UK"))
        f_us = pool.submit(fetch_us_eia_live_and_detail, eia_key, now_utc)
        f_oe = pool.submit(fetch_openelectricity_au, oe_key, now_utc, prev_countries.get("AU"))
        f_ca = pool.submit(fetch_canada_live, now_utc, prev_countries.get("CA"))
        f_tw = pool.submit(fetch_taiwan_live, now_utc, prev_countries.get("TW"))
        f_ar = pool.submit(fetch_argentina_cammesa, now_utc, prev_countries.get("AR"))
        f_br = pool.submit(fetch_brazil_ons, now_utc, prev_countries.get("BR"))
        f_nz = pool.submit(fetch_new_zealand_em6, now_utc, prev_countries.get("NZ"))
        f_owid = pool.submit(fetch_world_profiles_owid, now_utc, prev_profiles)
        f_ie = pool.submit(fetch_ireland_eirgrid, now_utc, prev_countries.get("IE"))
        f_fi = pool.submit(fetch_fingrid_fi, fingrid_key, now_utc)
        f_fr = pool.submit(fetch_rte_fr, rte_gen_id, rte_gen_secret, now_utc)
        f_dkbe = pool.submit(fetch_energinet_dk_and_elia_be, now_utc)
        f_grid = pool.submit(fetch_open_meteo_wind_solar_grid, now_utc)
        f_de = pool.submit(fetch_de_lu_detail, now_utc, prev_de_detail)
        f_gsi = pool.submit(compute_germany_gsi_map, now_utc, prev_gsi)
        f_chg = pool.submit(fetch_de_charging_plz, now_utc, prev_charging)

        eu_zones, eu_health = f_eu.result()
        uk_zones, uk_detail, uk_health = f_uk.result()
        us_zones, us_detail, us_health = f_us.result()
        oe_zones, au_detail, oe_health = f_oe.result()
        ca_snap, ca_detail, ca_health = f_ca.result()
        tw_snap, tw_detail, tw_health = f_tw.result()
        ar_snap, ar_detail, ar_health = f_ar.result()
        br_snap, br_detail, br_health = f_br.result()
        nz_snap, nz_detail, nz_health = f_nz.result()
        world_profiles, owid_health = f_owid.result()
        ie_snap, ie_detail, ie_health = f_ie.result()
        fi_snap, fi_health = f_fi.result()
        fr_snap, fr_nuc_mw, fr_nuc_pct, rte_health = f_fr.result()
        dk_co2, be_imb_price, be_sys_imb = f_dkbe.result()
        grid_points, grid_health = f_grid.result()
        de_detail, de_health = f_de.result()
        germany_gsi, gsi_health = f_gsi.result()
        charging_plz, chg_health = f_chg.result()

    all_zones.extend(eu_zones)
    source_health.append(eu_health)
    all_zones.extend(uk_zones)
    source_health.append(uk_health)
    if not us_zones and isinstance(prev_snapshot, dict):
        cached_us = [z for z in prev_snapshot.get("zones", []) if z.get("zone_id") == "US"]
        if cached_us:
            us_zones = cached_us
    if not us_detail and prev_us_detail:
        us_detail = prev_us_detail
        if us_health.get("status") != "OK":
            us_health = {
                "source_id": "us_eia",
                "status": "OK",
                "zones_updated": len(us_detail.get("regions", [])),
                "message": "US-EIA Cache erhalten (temporäres API-Timeout)",
            }
    if not de_detail and prev_de_detail:
        de_detail = prev_de_detail
    all_zones.extend(us_zones)
    source_health.append(us_health)
    all_zones.extend(oe_zones)
    source_health.append(oe_health)
    if ca_snap:
        all_zones.append(ca_snap)
    source_health.append(ca_health)
    if tw_snap:
        all_zones.append(tw_snap)
    source_health.append(tw_health)
    if ar_snap:
        all_zones.append(ar_snap)
    source_health.append(ar_health)
    if br_snap:
        all_zones.append(br_snap)
    source_health.append(br_health)
    if nz_snap:
        all_zones.append(nz_snap)
    source_health.append(nz_health)
    source_health.append(owid_health)

    by_id = {z["zone_id"]: z for z in all_zones}
    if ie_snap and "IE" not in by_id:
        by_id["IE"] = ie_snap
    source_health.append(ie_health)
    if "ES" not in by_id:
        es_ree = fetch_spain_ree_fallback(now_utc)
        if es_ree:
            by_id["ES"] = es_ree
    source_health.append(fi_health)
    if fi_snap:
        by_id["FI"] = fi_snap
    source_health.append(rte_health)
    if fr_snap:
        by_id["FR"] = fr_snap
    for dk_z, co2_val in dk_co2.items():
        if dk_z in by_id:
            by_id[dk_z]["co2_lifecycle"] = co2_val
            by_id[dk_z]["co2_direct"] = round(co2_val * 0.85, 1)
            by_id[dk_z]["source"] = "Energi Data Service (5-Min Live) + ENTSO-E"

    all_zones = list(by_id.values())
    existing_ids = {z["zone_id"] for z in all_zones}

    # Fetch DE live forecast deviation BEFORE the heavy sequential Energy-Charts batch (prevents HTTP 429)
    fc_dev = fetch_de_forecast_deviation(de_detail, prev_events)

    # Sequential Energy-Charts consumers + GIE/outages in parallel with ec_fallback
    ec_zones, ec_health = fetch_energy_charts_fallback(existing_ids, now_utc, prev_snapshot)
    all_zones.extend(ec_zones)
    existing_ids.update(z["zone_id"] for z in ec_zones)
    source_health.extend([ec_health, grid_health, de_health])

    # Carry over any transiently skipped LIVE zones (e.g. ENTSO-E Balkan/Baltic hiccups) for up to 6 hours
    now_ts = int(now_utc.timestamp())
    if isinstance(prev_snapshot, dict):
        for pz in prev_snapshot.get("zones", []):
            if not isinstance(pz, dict):
                continue
            zid = pz.get("zone_id")
            if (
                zid
                and zid not in existing_ids
                and pz.get("data_tier") == "LIVE"
                and (now_ts - int(pz.get("updated_utc", 0))) <= 21600
            ):
                all_zones.append(pz)
                existing_ids.add(zid)

    fx_eur = fetch_fx_eur(now_utc, prev_snapshot)

    # Attach Elexon BMRS UK GBP/MWh price slots to UK detail region before building eu_prices_cache & global_details
    if isinstance(uk_detail, dict) and isinstance(uk_detail.get("regions"), list):
        uk_main_reg = next((r for r in uk_detail["regions"] if r.get("id") == "UK"), None)
        if uk_main_reg is not None:
            uk_gbp, _ = fetch_uk_elexon_prices(now_utc, fx_eur)
            if uk_gbp:
                uk_main_reg["price_currency"] = "GBP"
                uk_main_reg["price_source"] = "Elexon BMRS Market Index (GBP/MWh)"
                uk_main_reg["price_slots"] = uk_gbp

    eu_price_cache, price_health = update_eu_prices_cache(
        now_utc, de_detail["prices"] if de_detail else [], prev_prices, fx_eur=fx_eur
    )
    source_health.append(price_health)

    for z in all_zones:
        sp = lookup_current_spot(eu_price_cache, z["zone_id"], now_ts)
        if sp is not None:
            z["spot_eur_mwh"] = round(sp, 2)

    non_eu_price_map = {
        "AU-NEM": extract_non_eu_eur_spot(au_detail, fx_eur, now_ts),
        "CA": extract_non_eu_eur_spot(ca_detail, fx_eur, now_ts),
        "NZ": extract_non_eu_eur_spot(nz_detail, fx_eur, now_ts),
    }
    for z in all_zones:
        if z.get("spot_eur_mwh") is None and z.get("zone_id") in non_eu_price_map:
            sp_ne = non_eu_price_map[z["zone_id"]]
            if sp_ne is not None:
                z["spot_eur_mwh"] = sp_ne

    trade_de, trade_health = update_trade_balance_de(now_utc, prev_trade)
    source_health.extend([trade_health, gsi_health])

    expansion_gas, exp_health = fetch_expansion_and_gas(now_utc, prev_exp, gie_key, charging_plz)
    source_health.append(exp_health)

    grid_events, events_health = fetch_grid_events(
        now_utc, prev_events, entsoe_key, ntp_id, ntp_secret, fr_nuc_mw, fr_nuc_pct, be_imb_price, be_sys_imb, fc_dev
    )
    source_health.extend([events_health, chg_health])

    global_countries_out: dict[str, dict] = {}
    for ck, entry in (
        ("AU", au_detail),
        ("UK", uk_detail),
        ("CA", ca_detail),
        ("TW", tw_detail),
        ("IE", ie_detail),
        ("AR", ar_detail),
        ("BR", br_detail),
        ("NZ", nz_detail),
    ):
        if isinstance(entry, dict) and entry.get("regions"):
            global_countries_out[ck] = entry

    global_history = update_global_history(now_utc, us_detail, global_countries_out, de_detail, prev_global_history)

    global_details = {
        "generated_at_utc": now_ts,
        "fx_eur": fx_eur,
        "countries": global_countries_out,
    }

    snapshot = {
        "meta": {
            "generated_at_utc": now_ts,
            "generated_at": now_utc.isoformat(),
            "pipeline_version": "1.10.2",
            "live_zones_count": len(all_zones),
            "sources": source_health,
            "fx_eur": fx_eur,
            "latest_app": APP_RELEASE_MANIFEST,
        },
        "zones": all_zones,
        "flows": de_detail["flows"] if de_detail else [],
    }

    (OUT_DIR / "world_snapshot.json").write_text(
        json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    (OUT_DIR / "global_details.json").write_text(
        json.dumps(global_details, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    (OUT_DIR / "wind_solar_grid.json").write_text(
        json.dumps(
            {"generated_at_utc": now_ts, "points": grid_points},
            separators=(",", ":"),
        ),
        encoding="utf-8",
    )
    (OUT_DIR / "eu_prices_cache.json").write_text(
        json.dumps(eu_price_cache, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    (OUT_DIR / "trade_balance_de.json").write_text(
        json.dumps(trade_de, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    if germany_gsi:
        (OUT_DIR / "germany_gsi_map.json").write_text(
            json.dumps(germany_gsi, ensure_ascii=False, separators=(",", ":")),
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
    if expansion_gas:
        (OUT_DIR / "expansion_and_gas.json").write_text(
            json.dumps(expansion_gas, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
    if grid_events:
        (OUT_DIR / "grid_events.json").write_text(
            json.dumps(grid_events, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
    if charging_plz:
        (OUT_DIR / "de_charging_plz.json").write_text(
            json.dumps(charging_plz, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
    if world_profiles:
        (OUT_DIR / "world_profiles.json").write_text(
            json.dumps(world_profiles, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
    if global_history:
        (OUT_DIR / "global_history.json").write_text(
            json.dumps(global_history, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )

    publish_encrypted_pages(feed_key_hex, feed_slug)
    print(f"Snapshot generated v1.10.0: {len(all_zones)} live zones, global_countries={len(global_countries_out)}, global_history={len((global_history or {}).get('countries', {}))}, de_7d_prices={len((global_history or {}).get('de_lu_prices_7d', []))}, world_profiles={len((world_profiles or {}).get('countries', {}))}, prices={len(eu_price_cache.get('zones', {}))}, trade_periods={len(trade_de.get('periods', {}))}, gsi_districts={len((germany_gsi or {}).get('scores', {}))}.")


if __name__ == "__main__":
    main()
