# ReGrid – Kostenlose GitHub-Snapshot-Pipeline (5-Minuten-Einrichtung)

Mit dieser kostenlosen GitHub-Pipeline (0 € auf einem **öffentlichen** GitHub-Account) sammelt GitHub alle 30 Minuten die kompletten Europa-/Welt-Live-Daten sowie das Open-Meteo Wind- & Solar-Gitter ein. Deine ReGrid-App (und die Handys von Familie & Freunden) laden beim Öffnen der Karte dann nur noch **eine einzige ~60 KB JSON-Datei** in unter 0,3 Sekunden – ohne Homeserver und ohne API-Rate-Limits.

## Schritt-für-Schritt-Anleitung

1. **Neues öffentliches Repository bei GitHub anlegen**
   * Name z. B.: `regrid-data-pipeline`
   * Sichtbarkeit: **Public** *(wichtig: nur bei öffentlichen Repos sind GitHub Actions kostenlos & unbegrenzt!)*
2. **Dateien hochladen**
   * Lade die Dateien aus dem Ordner `github-pipeline/` in dein neues Repo hoch:
     * `fetch_snapshot.py`
     * `.github/workflows/update_snapshot.yml`
3. **Kostenlosen ENTSO-E Token als GitHub Secret hinterlegen (empfohlen)**
   * Kostenlos registrieren auf [transparency.entsoe.eu](https://transparency.entsoe.eu/), E-Mail an `transparency@entsoe.eu` mit Betreff `Restful API access`.
   * Im GitHub-Repo unter **Settings → Secrets and variables → Actions → New repository secret**:
     * Name: `ENTSOE_API_KEY` · Value: *dein Token*
     * *(Optional für USA)* Name: `EIA_API_KEY` · Value: *dein kostenloser Key von eia.gov*
   * *(Auch ohne ENTSO-E-Secret funktioniert die Pipeline direkt mit UK NESO + Energy-Charts Fallback + Open-Meteo Windgitter!)*
4. **Ersten Durchlauf starten**
   * Im Repo auf **Actions → Update ReGrid World Snapshot → Run workflow** klicken.
   * Nach ca. 30 Sekunden existiert der `data`-Branch mit `world_snapshot.json` und `wind_solar_grid.json`.
5. **URL in ReGrid eintragen**
   * Öffne **ReGrid → Mehr (Einstellungen) → GitHub-Snapshot & Systemstatus**
   * Trage dort ein:
     `https://raw.githubusercontent.com/<DEIN-GITHUB-NAME>/regrid-data-pipeline/data`
   * Tippe auf **„Alle Datenquellen & GitHub-Snapshot jetzt prüfen“** – fertig!
