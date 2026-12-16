# ReGrid Data Pipeline

Serverless GitHub Actions snapshot pipeline for the **ReGrid** Android app.

Runs every 30 minutes (`:07` and `:37`) and publishes two compact JSON files to the `data` branch:
- `world_snapshot.json` — Live European & UK grid metrics + `meta` health block
- `wind_solar_grid.json` — Compact Open-Meteo wind vector & solar irradiance grid

### Optional Secrets (Settings → Secrets and variables → Actions)
- `ENTSOE_API_KEY` — Free ENTSO-E Transparency security token for full 24+ European zone live mix & wholesale prices
- `EIA_API_KEY` — Free U.S. EIA Open Data key
