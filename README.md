# ReGrid Data Pipeline

> **All rights reserved. Private, non-commercial use only.**
> Automated scraping, bulk mirroring, or commercial redistribution of the generated data feeds or code in this repository is strictly prohibited.

Non-commercial snapshot pipeline (`v1.6`) for the **ReGrid** Android app.
Generates AES-256-GCM encrypted snapshots via GitHub Actions on GitHub Pages with an empty `noindex` root (`pages/index.html`). No plaintext bulk data or personal API credentials are stored in this repository.

### Data Sources & Mandatory Attributions
- **Fraunhofer ISE Energy-Charts**: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **ENTSO-E Transparency Platform** (`A75` generation mix & `A77`/`A80` unavailabilities): [CC BY 4.0 / Open Data](https://transparency.entsoe.eu/)
- **U.S. Energy Information Administration (EIA)**: Public Domain (U.S. Federal Government Open Data; not an official EIA product)
- **Open Electricity (The Superpower Institute)**: *Data sourced from Open Electricity (The Superpower Institute), licensed under CC BY-NC 4.0* (compact summary for AU NEM & WEM)
- **GIE (Gas Infrastructure Europe)**: *AGSI+ & ALSI+ platforms*
- **Fingrid Open Data**: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **RTE France (éCO2mix)**: *Licence Ouverte / Open Licence 2.0 (Etalab)*
- **Energi Data Service (Energinet Denmark)**: *Conditions for use of Danish public-sector data*
- **Elia Open Data (Belgium)**: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **UK NESO Carbon Intensity API**: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Open-Meteo Weather API**: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) (non-commercial)
- **Bundesnetzagentur / SMARD.de, Ladesäulenregister & MaStR**: [DL-DE-BY-2.0](https://www.govdata.de/dl-de/by-2-0)
- **Netztransparenz.de** (4 German TSOs): Compact daily balancing/reBAP KPIs with source attribution to *Netztransparenz.de*

*Disclaimer: Private, non-commercial hobby project for friends and family. Not affiliated with or endorsed by any grid operator or government agency.*
