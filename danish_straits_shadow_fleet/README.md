# Danish Straits Shadow-Fleet OSINT Pipeline

An end-to-end open-source maritime intelligence (OSINT) pipeline measuring Russian shadow-fleet evasion and regulatory displacement in the Danish Straits using **zero paid satellite AIS feeds, zero commercial ownership databases, and zero classified intelligence**.

By combining 24 months of public Danish Maritime Authority (DMA) AIS telemetry with OpenSanctions vessel registries, this project evaluates Denmark's 2025 anchorage enforcement crackdowns and demonstrates how "negative-signal" behavioral telemetry—specifically underway pilotage refusal in the Great Belt—surfaces unsanctioned Russian-oil carriers for analyst triage.

---

## Headline Findings

| Analytical Dimension | Key Result |
| :--- | :--- |
| **Dataset Scope** | **24 months** (Jul 2024 – Jun 2026; fixed mid-month rule, days 10–16 = **168 days**); **10,694** raw tanker tracks (**10,675** active tracks across **2,801** unique vessels after excluding 19 stationary detention rows from *EVENTIN*, IMO `9308065`); **944** clean interior deep-draught ($\ge 11.0\text{ m}$) Great Belt transits (**630** northbound, **242** southbound). |
| **Skagen Anchorage Displacement** | Known dark-fleet stopping at Skagen fell monotonically from **13.0%** (Pre) to **7.4%** (Wave 1) to **3.6%** (Wave 2), while unsanctioned commercial traffic remained stable (14.1% $\rightarrow$ 14.2% $\rightarrow$ 13.3%). Vessel-clustered Difference-in-Differences (DiD) estimates a net drop of **-5.73 pp** ($p = 0.016$) in Wave 1 and **-8.60 pp** ($p = 0.0001$; **-8.77 pp** with size/draught controls) in Wave 2. Within-vessel fixed effects across **1,665** repeat hulls strengthen the estimate to **-7.32 pp** ($p = 0.0063$) and **-9.65 pp** ($p = 0.0002$). Dark-fleet bunkering in Danish waters hovered near a floor throughout (1.12% $\rightarrow$ 0.53% $\rightarrow$ 1.02%) compared to 11.31% $\rightarrow$ 10.75% $\rightarrow$ 14.84% for baseline tankers. |
| **Persistent Underway Pilotage Refusal (Route T)** | Open-registry dark-fleet tankers exiting the Baltic refused Danish pilotage at **19.69%** (`51/259`) versus **3.68%** (`13/353`) for unsanctioned northbound deep-draught tankers (Fisher $p < 0.0001$), remaining elevated across enforcement waves (16.7% $\rightarrow$ 20.0% $\rightarrow$ 23.1%). Directional placebos validate pilot-boat detection: **99.59%** of all southbound deep-draught tankers accepted DanPilot escort (`1/242` refused vs. `64/630` or 10.16% northbound), and restricting strictly within unsanctioned vessels (`ever_dark = 0`, comparable median draughts of `12.5 m` NB vs. `13.0 m` SB) yields **3.68%** NB (`13/353`) vs. **0.43%** SB (`1/231`). |
| **The Russian-Flag Paradox (`MID 273`)** | As Moscow reflagged hulls onto its national registry, northbound Russian-flagged shadow transits surged **14-fold** (`1` $\rightarrow$ `3` $\rightarrow$ `14`), yet complied with Danish pilotage **100% of the time**: `0/18` refusals on clean interior transits (95% Wilson CI `[0.00%, 17.59%]` vs. `19.69%` open-flag dark, Fisher $p = 0.052$) and `0/25` across all deep-draught northbound transits (CI `[0.00%, 13.32%]` vs. `19.65%` / `68/346`, Fisher $p = 0.007$). |
| **Behavioral Pilotage Triage (Layer 1)** | Filtering unsanctioned (`ever_dark = 0`) deep-draught northbound transits by Route T pilotage refusal surfaced **10 hulls** (`13` refusals)—including clustered Greek/Turkish operators (*New Shipping Ltd*, *Besiktas*) and *Star Marine* SPVs—all **10** of which were independently verified lifting Russian Baltic crude or petroleum products (**9** unambiguous open-water refusals with `0` mins within `600 m` of a pilot boat, plus **1** threshold-sensitive edge case). |

---

## Key Visuals

### 1. Skagen Anchorage Collapse
![Skagen Enforcement Collapse](figures/fig1_skagen_enforcement.png)

### 2. Persistent Pilotage Refusal & the Russian-Flag Paradox
![Great Belt Pilotage Architecture](figures/fig2_pilotage_architecture.png)

*(Supplementary monthly bunkering and quarterly pilotage time-series charts are stored in `figures/fig3_event_study_24m.png`.)*

---

## Methodology & Architecture

1. **Watchlist Linkage (`src/01_build_watchlist.py`):** Parses public OpenSanctions bulk vessel records (`opensanctions_vessels.csv`, snapshot **2026-11-19**) into IMO-keyed (`9,492` IMOs; `2,139` sanctioned/known shadow across U.S. OFAC, EU, UK FCDO, Canada, Switzerland, and Ukraine GUR feeds) and MMSI-fallback Parquet tables. Watchlist membership is held fixed as a retrospective cohort to prevent post-treatment sample switching, though this pools pre- and mid-window designation dates (see *Robustness, Sensitivity & Limitations* below).
2. **Streaming AIS ETL & Spatial Matching (`src/02_run_event_study_pipeline.py`):** Streams daily DMA AIS ZIP archives in 500k-row chunks, downsamples Tanker and Pilot pings to 1-minute resolution, auto-deletes raw archives to keep disk usage under ~3 GB, and computes two behavioral signals month-by-month using `SciPy` `cKDTree` spatial indexing:
   - **Skagen Stopping & Bunkering:** Tankers maintaining $\le 1.5\text{ knots}$ for $\ge 60\text{ minutes}$ inside Skagen Red ($57.55^\circ\text{N}$ to $57.95^\circ\text{N}$, $10.45^\circ\text{E}$ to $11.10^\circ\text{E}$), and all-to-all tanker pairs lingering within `250 m` for $\ge 60\text{ minutes}$.
   - **Route T Pilotage Rendezvous:** Clean interior passages (trimmed 18 hours from each 7-day boundary) by deep-draught ($\ge 11.0\text{ m}$, IMO `SN.1/Circ.263` threshold) tankers matched against Danish pilot boats (`MID 219/220` or `DANPILOT/LODS`) within `450 m` ($\ge 2\text{ minutes}$ within `600 m`).
3. **Primary Event-Study Analysis & Triage (`notebooks/event_study_analysis.ipynb`):**
   - Vessel-clustered 3-regime DiD regressions across Wave 1 (Feb 2025 Skagen PSC push) and Wave 2 (Oct 2025 crackdown), size/draught covariate controls, and directional pilotage placebos.
   - Unsanctioned northbound pilotage-refusal screening (`10` IMOs, exported to `results/triage_unsanctioned_refusers.csv`).
4. **Post-Estimation Stress Tests (`notebooks/robustness_and_sensitivity.ipynb`):**
   - Vessel (`vessel_id`) fixed-effects Skagen regressions, balanced Pre+Post stayer models, and pre-stopper attrition checks.
   - Distance/duration sensitivity grids (`100 m`–`1,500 m`) for pilotage matching, Wilson confidence bounds for `MID 273` compliance, within-unsanctioned directional placebos, and a reproducible 20-vessel random control sample of complying unsanctioned northbound hulls (`results/layer1_control_sample_20.csv`).

---

## Robustness, Sensitivity & Limitations

All baseline estimates above are stress-tested in [`notebooks/robustness_and_sensitivity.ipynb`](notebooks/robustness_and_sensitivity.ipynb). Key audit findings and methodological boundaries:

- **Skagen Composition, Attrition & Fixed Effects:** Monthly dark-fleet tracks declined from `63.7/mo` (Pre) to `47.5/mo` (Wave 1) and `43.8/mo` (Wave 2) while baseline traffic held steady (`395.3` $\rightarrow$ `397.8` $\rightarrow$ `386.2/mo`), raising the concern that pooled DiD could reflect fleet turnover rather than within-hull behavior change. Pre-crackdown Skagen stoppers did not disproportionately exit in Wave 1 (`60.9%` retention vs. `52.4%` for non-stoppers; `41.3%` vs. `48.9%` in Wave 2). Re-estimating Skagen stopping on the clean control baseline (`ever_shadow_all = 0`, where pooled DiD is `-5.68 pp` / `-8.59 pp`) with **vessel (`vessel_id`) fixed effects** (`9,519` transits across `1,665` repeat hulls; `150` dark hulls observed in Pre $\cap$ Wave 1 and `133` in Pre $\cap$ Wave 2) *strengthens* the drop to **-7.32 pp in Wave 1 ($p = 0.0063$)** and **-9.65 pp in Wave 2 ($p = 0.0002$)**. Restricting strictly to balanced Pre+Post stayers (`7,697` transits across `1,059` hulls) yields **-7.40 pp** ($p = 0.0076$) and **-9.62 pp** ($p = 0.0002$).
- **Pre-Trends & Staggered Sanctions Caveats:** Pre-enforcement slope testing (`-1.25 pp/month`, SE `0.80`, $p = 0.115$) reflects limited statistical power rather than airtight proof of zero pre-trend. In addition, `ever_dark` is coded as a fixed cohort rather than time-varying sanction designation dates, so designation effects and Danish enforcement effects are pooled. Results should be interpreted as strong quasi-experimental displacement evidence rather than fully staggered causal identification.
- **Bunkering Floor Effect (No DiD Claim):** Dark-fleet bunkering in Danish waters was already near zero prior to enforcement (`1.12%` Pre $\rightarrow$ `0.53%` Wave 1 $\rightarrow$ `1.02%` Wave 2), whereas unsanctioned commercial bunkering rose (`11.31%` $\rightarrow$ `10.75%` $\rightarrow$ `14.84%`). Because of this near-zero floor and upward drift in the comparison group, bunkering is reported strictly as a descriptive baseline rather than a DiD treatment effect.
- **Pilotage Uncertainty & Small-Sample Bounds:** Wave interaction terms on dark-fleet pilotage refusal carry wide standard errors (`±10 pp` confidence bands), and Skagen PSC inspections do not legally bind underway Route T vessels; pilotage refusal is therefore framed as *persistently elevated* rather than a measured enforcement failure. For the Russian-flag (`MID 273`) divergence, the strict clean interior sample (`0/18`, 95% Wilson CI `[0.00%, 17.59%]`) overlaps slightly with the lower bound of open-flag dark refusal (`[15.31%, 24.96%]`, Fisher $p = 0.0519$), though expanding to all deep-draught northbound transits (`0/25`, CI `[0.00%, 13.32%]` vs. `68/346` / `19.65%`, CI `[15.81%, 24.16%]`, Fisher $p = 0.0071$) separates the intervals cleanly. Given small `MID 273` counts, this pattern is treated as an early behavioral signal rather than a settled law.
- **Threshold Audit (`GATTACA`) & Triage Scope:** Of the 10 unsanctioned Route T refusers surfaced by Layer 1, **9** recorded `0` minutes within `600 m` of a Danish pilot boat (`min_dk_pilot_dist_m` from `682 m` to `∞`). One vessel (*GATTACA*, IMO `9388807`) passed within `106.6 m` for `1` minute (`mins_dk_within_600m = 1`), failing the $\ge 2$-minute boarding-duration filter (confirmed transfers typically spend `5–42` minutes within `600 m`) and representing a threshold-sensitive edge case. More broadly, declining optional Route T pilotage can reflect commercial cost savings as well as shadow-fleet risk avoidance, and lifting Russian oil on an unsanctioned vessel is not automatically a sanctions violation. Layer 1 functions as an analyst tipping-and-cueing filter whose precision lift over baseline Russian-oil traffic can be benchmarked against the exported 20-hull complying control sample (`results/layer1_control_sample_20.csv`). Secondary experimental filters (broad flag-hopping and pre-selected Skagen stoppers) were excluded from core claims due to commercial vessel-sale noise and regression-to-the-mean bias.

---

## Repository Structure

```text
danish_straits_shadow_fleet/
├── README.md
├── requirements.txt
├── .gitignore
├── src/
│   ├── 01_build_watchlist.py              # OpenSanctions IMO/MMSI Parquet builder
│   └── 02_run_event_study_pipeline.py     # Resumable 24-month DMA AIS ETL & cKDTree engine
├── notebooks/
│   ├── event_study_analysis.ipynb         # Primary DiD regressions, placebos, triage & figures
│   └── robustness_and_sensitivity.ipynb   # Vessel FE, attrition, threshold audit & control sampler
├── results/
│   ├── MASTER_ES_panel.parquet            # Aggregated 24-month tanker transit panel
│   ├── MASTER_ES_route_t.parquet          # Great Belt (Route T) pilotage rendezvous table
│   ├── MASTER_ES_bunkering.parquet        # Tanker-to-tanker bunkering proximity table
│   ├── triage_unsanctioned_refusers.csv   # Exported Layer 1 unsanctioned pilotage refuser roster
│   └── layer1_control_sample_20.csv       # Random seed=42 control sample of complying NB hulls
└── figures/
    ├── fig1_skagen_enforcement.png
    ├── fig2_pilotage_architecture.png
    └── fig3_event_study_24m.png
```

---

## Reproducibility

Raw DMA daily AIS archives (~150+ GB uncompressed across 168 days) and intermediate ping-level Parquet files are excluded via `.gitignore`.

### Fast Reproduction (Recommended — Uses Committed Aggregated Tables)
1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. Run `notebooks/event_study_analysis.ipynb` and `notebooks/robustness_and_sensitivity.ipynb` directly against the committed `results/MASTER_ES_*.parquet` files to regenerate all statistical tables, stress tests, triage rosters, and figures.

### Full Raw ETL Reproduction (From Public DMA Archives)
1. Download the public OpenSanctions bulk vessel dataset (`opensanctions_vessels.csv`) from [OpenSanctions](https://www.opensanctions.org/datasets/default/) into the repository root and run:
   ```bash
   python src/01_build_watchlist.py
   ```
2. Run the resumable 24-month DMA AIS ingestion and spatial matching pipeline (downloads public daily archives directly from the Danish Maritime Authority):
   ```bash
   python src/02_run_event_study_pipeline.py
   ```

---

## Data Sources
- **AIS Telemetry:** [Danish Maritime Authority (DMA) Historical AIS Data](https://web.ais.dk/aisdata/) (Public Domain)
- **Sanctions & Shadow-Fleet Watchlists:** [OpenSanctions](https://www.opensanctions.org/) consolidated maritime dataset (U.S. OFAC SDN/CSL, EU, UK FCDO, Canada SEMA, Switzerland SECO, Ukraine GUR *War & Sanctions*)
