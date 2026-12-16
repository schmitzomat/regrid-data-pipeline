# ReGrid Data Pipeline

Non-commercial, open-data serverless snapshot pipeline for the **ReGrid** Android app.

Runs every 30 minutes (`:07` and `:37`) and publishes three compact JSON files to the `data` branch:
- `de_lu_detail.json` — DE-LU 15-min wholesale prices, 48h generation mix, flows, installed power & 5-day weather
- `world_snapshot.json` — Live European, UK & U.S. grid carbon intensity / renewable shares + `meta` health block
- `wind_solar_grid.json` — Open-Meteo wind vector & solar irradiance grid

### Data Sources & Open Licenses
- **Fraunhofer ISE Energy-Charts**: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **ENTSO-E Transparency Platform** (generation mix `A75` only): [CC BY 4.0 / Open Data](https://transparency.entsoe.eu/)
- **U.S. Energy Information Administration (EIA)**: Public Domain (U.S. Federal Government Open Data; not an official EIA product)
- **UK NESO Carbon Intensity API**: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Open-Meteo Weather API**: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) (non-commercial)
- **Bundesnetzagentur / SMARD.de**: [DL-DE-BY-2.0](https://www.govdata.de/dl-de/by-2-0)

*Disclaimer: Private, non-commercial community project. Not affiliated with or endorsed by any grid operator or government agency.*
