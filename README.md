# Matrix Watcher

[Meet the cat](https://matrixwatcher.space) · [Open dataset](https://huggingface.co/datasets/amois3/matrix-watcher-multidomain) · [License](LICENSE) · [Author](https://moisejevs.com)

Matrix Watcher is an open observation experiment. It records public measurements, checks whether each source was available, flags unusual readings, and asks whether events in different domains coincide more often than timing controls suggest. It does not establish that reality is a simulation, explain a coincidence, or offer a validated forecast. It does publish predictions in advance and scores them in the open, misses included. No cross-domain discovery has been independently confirmed.

The public site has dedicated, crawlable pages for the [project overview](https://matrixwatcher.space/about/), [methodology](https://matrixwatcher.space/methodology/), [data sources](https://matrixwatcher.space/data-sources/) and [research status](https://matrixwatcher.space/research/). The XML sitemap lists canonical HTML pages, and `robots.txt` permits search and assistant crawlers to read them while excluding internal JSON APIs. `/llms.txt` is a compact orientation file for systems that choose to use it; it is not a ranking shortcut or a guarantee of AI citations.

The site is a black cat, cut into seven slices, one per domain. She walks through real days, and each stored unusual reading knocks its slice aside. When three domains do that within 15 minutes, she walks past twice. The same cat leads through the latest coincidences, a test with one real and eight shuffled summers, the running study, the predictions and the seven domains. Numbers come from `/snapshots/site.json`, refreshed every minute; when a report is missing or old, the page says so. Missing data are shown as missing, never as a quiet day. The test uses only the closed days from 1 June to 23 September 2026, so nobody can run an interim test of the frozen study. The daily research job also stores how much of each finished day every source covered (`logs/research/day-coverage.json`), which tells where the cat was blind. The future screen publishes no interim significance test. After its 2027-01-23 UTC endpoint the report needs a coverage and control review; even a low adjusted p-value remains exploratory and needs independent replication. Scientific claims and this README change only after that review, not automatically when an event or p-value appears.

Visitors can opt into **PWA Web Push** by choosing "Tell me when it opens". Research notifications are sent when a frozen future-study endpoint report becomes available for review, when a future-data-tested signal passes the [public gate](https://matrixwatcher.space/api/predictions) (normally none does), or when an independently replicated finding is manually published. A separate topic announces glitches, the moments of the first page: three domains within 15 minutes, and a rarer message for four or more. Each message names the signals, says how often such a moment came in the reference summer and never calls it a discovery. An announced glitch is repeated only once, if late data (USGS reports earthquakes about 20 minutes late) make it a rare one. The present site does not offer this topic yet; browsers that chose it earlier keep it. A two-minute systemd timer polls published reports and observations, keeps per-browser delivery receipts in a private SQLite file, retries transient delivery failures and removes expired subscriptions. A browser test button checks the subscription. The private VAPID key and subscription endpoints live under `logs/push/`, outside Git; they must survive deploys and be backed up privately. Notifications require explicit browser permission and device support; delivery is best effort, so the site and its API remain the authoritative public record. On iOS/iPadOS, users must add the site to the Home Screen before opting in. Unsubscribing removes that browser's server record.

The [public findings registry](research/findings.json) starts empty. It is an **editorial gate**, never written by anomaly detectors, p-value calculations or the push dispatcher. To publish a finding, review source and pipeline coverage, the frozen analysis and all timing controls, then document an independent replication. A reviewed change to the registry must provide a stable `id`, clear `title`, `status: "independently_replicated"`, UTC `published_at` Unix seconds, and HTTPS `report_url` and `replication_url`; update this README and `web/static/seo/research.html` at the same time. The [registry API](https://matrixwatcher.space/api/research/findings) puts a published finding on the first page. Publishing an entry then sends one research push to existing opted-in browsers. A promising endpoint report alone never enters the registry.

## What is running

The live configuration monitors **16 sources**: 11 can produce anomaly events, one is a calculated covariate, and four provide context. Counts are sources, not independent experiments. Related feeds can share a physical process or an upstream API.

| Source | Observation | Role / domain |
| --- | --- | --- |
| Crypto | Binance BTC and ETH market data | Anomaly / markets |
| Blockchain | Block timing from public nodes | Anomaly / blockchain |
| Quantum RNG | Hardware random samples from LFDR (ID Quantique) or ANU; every sample names its device | Anomaly / quantum |
| Space weather | NOAA geomagnetic Kp and related values | Anomaly / heliophysics |
| Solar wind | NOAA speed, density and interplanetary magnetic field | Anomaly / heliophysics |
| Solar activity | NOAA radio flux, X-rays and protons | Anomaly / heliophysics |
| Earthquakes | USGS seismic feed | Anomaly / geophysics |
| Volcanoes | Smithsonian/USGS activity reports | Anomaly / geophysics |
| Weather | Open-Meteo **model estimate** for New York | Anomaly / atmosphere |
| News | Newly seen headlines from four public RSS feeds | Anomaly / human activity |
| Wikipedia | Non-bot edits from Wikimedia EventStreams | Anomaly / human activity |
| Earth tides | Locally calculated gravitational tide | Covariate / geophysics; no anomaly vote |
| NASA fireballs | [CNEOS catalogue](https://ssd-api.jpl.nasa.gov/doc/fireball.html), sometimes published days late | Context / astronomy |
| RIPE Atlas | Paired K-root and F-root pings from a fixed panel of 18 public probes | Context / network |
| Weather Grid | Six-city [Open-Meteo model](https://open-meteo.com/en/docs) estimates | Context / atmosphere |
| Global Stations | Physical airport [METAR observations](https://aviationweather.gov/data/api/) in six world regions | Context / atmosphere |

Each network has several independent providers. When one fails, the next is asked and the failed one rests for a growing time. Blockchain readings keep the provider, source block time and collection time separately. Aggregate fallback APIs can report a block height without the time of that block; those readings remain visible as partial coverage and are excluded from block-interval detection. Bitcoin's optional full-block details are fetched only when the head changes, so a slow detail endpoint cannot discard a valid block-time observation. Bitcoin difficulty is read from the provider when available; otherwise it is derived from compact `bits` and labeled as derived. The coverage report also shows observed poll coverage and complete-reading coverage since the collector started, once enough expected polls have elapsed.

The model grid covers New York, Riga, São Paulo, Cape Town, Tokyo and Sydney. The physical station panel uses nearby airports KJFK, EVRA, SBGR, FACT, RJTT and YSSY. The METAR feed makes one batch request every ten minutes. It stores each source observation time and raw report, validates station identity, location, age and values, and shows missing or stale reports. A repeated poll of one METAR is still one observation. An airport altimeter setting is not the same measurement as model surface pressure, and airport locations differ from city centres. These weather context feeds are **not** six extra anomaly votes.

### Earthquakes: observations, not advance predictions

The USGS feed collects global M4.5+ events. The live detector records named earthquake anomalies and the coverage report shows whether collection is working. A legacy pattern tracker also stored frequencies of M6+ events following other detected conditions. It used the most common region among matched *past* events as a label. The one-hour aggregate could repeat the same earthquake on successive polls, so these matched-condition counts are not independent earthquake outcomes. This is not a trained model of the next earthquake's location: it has no frozen geographic/time/magnitude target, prospectively scored hits and misses, calibrated probability, or comparison with a seismic base rate. The legacy tracker no longer updates seismic associations or emits earthquake forecast entries; the historical records remain for exploratory audit.

The only seismic prediction concerns aftershocks. After an earthquake of M6 or more, the [open predictions](#open-predictions-suspects-and-strange-moments) state the chance of another M4.5+ within 150 km and 24 hours, under fixed rules and next to a plain base rate. It says nothing about where or when the next main shock will come, and it is not a warning.

To study spatial seismic risk honestly, a new protocol would first fix regions, a magnitude threshold, horizon, forecast issuance times and a historical seismicity baseline. It would log probability for **every region and interval before the outcome**, score all misses as well as hits on future complete data, and compare skill with the baseline over a sufficiently long period. Such a probability forecast would still not identify the time, place and magnitude of the next individual earthquake. See the [USGS explanation](https://www.usgs.gov/faqs/can-you-predict-earthquakes).

## From a reading to a finding

1. The collector polls or streams enabled sources and stores timestamped raw JSONL readings. [Coverage](https://matrixwatcher.space/api/coverage) combines raw-reading freshness with the collector's current health endpoint and poll counts since collector restart; a newly failed poll is shown even if an older saved reading is still fresh. Low observed poll coverage, incomplete readings and recently unqueued events are marked for review. If collector health cannot be reached, its status is marked unavailable. Newly stored anomalies keep separate `source_event_at`, `published_at`, `observed_at` and `detected_at` fields. Unknown upstream times remain null. An earthquake's USGS origin is an event time; a volcano feed's weekly date is a publication time, not eruption onset. The legacy `timestamp` is retained for older analyses, not silently rewritten. Use the coverage report to judge the measurements.
2. The live `HybridDetector` uses rolling robust deviations where appropriate and explicit thresholds for named physical events. USGS earthquakes are identified individually, news bursts count newly seen headlines, and a sample from verified quantum hardware (LFDR or ANU) is required for the quantum stream. Cached or substitute data do not become quantum or weather anomalies.
3. The live cluster detector groups anomalies within **30 seconds** and counts distinct domains. Solar activity, solar wind and geomagnetic Kp count as one heliophysics domain; news and Wikipedia share human activity. USGS reports an earthquake about 22 minutes after it happens (median), so earthquakes hardly ever enter these live groups; the 15-minute moments on the site use the time of the event instead. The level describes the number of domains observed in a time window. It is **not** a p-value, a proof of causation, or a calibrated probability.
4. The daily **Evidence Lab** also examines distinct three-domain episodes within 30 seconds, 5 minutes and 15 minutes. It compares them with within-month whole-day shifts of domain event trains and adjusts across those three windows. The historical analysis is exploratory because the method was refined after seeing historical data. [Current report](https://matrixwatcher.space/api/evidence).
5. The **Observation Atlas** audits the previous 30 complete UTC days of raw records. Its figures for 30 seconds, 5 minutes, 15 minutes and 1 hour estimate when a hypothetical event could overlap a usable poll or stream interval. They do not measure detector power, joint multi-source availability or upstream reporting delay. The **Lag Lab** compares six predeclared directed pairs at two lag bands against a shifted-time control and adjusts all twelve comparisons. A solar-wind → geomagnetic pair is a known-physics check, not a new discovery. [Atlas](https://matrixwatcher.space/api/research/quality) · [Lag Lab](https://matrixwatcher.space/api/research/lags).
6. Two studies use **future observations from 2026-09-24 00:00 to 2027-01-22 00:00 UTC**. The lag screen freezes its twelve comparisons and does not issue interim p-values. The append-only [Forecast Audit](https://matrixwatcher.space/api/research/forecast-audit) records five frozen candidate probabilities before their target outcomes and compares binary Brier scores with a frozen matched-timing baseline. A negative outcome is scored only with adequate target coverage. The two quantum rules accept ANU samples only, so they issue no forecasts while LFDR is the source. Neither study automatically promotes a rule to the public list of [validated signals](https://matrixwatcher.space/api/predictions); endpoint review and independent replication are still required.
7. The **pairwise matrix** compares all 21 pairs of domains within 15 minutes, and the 42 directed pairs at a lag of 1 to 6 hours, with 5,000 shifted controls. The weekly **model probe** asks whether other domains help LightGBM and a small neural network to predict a domain better than its own history. Both are exploratory and carry a known-physics check. [Matrix](https://matrixwatcher.space/api/research/matrix) · [Model probe](https://matrixwatcher.space/api/research/ml-probe) · [Notebook](research/notebooks/nonlinear_matrix_probe.ipynb).

The RIPE Atlas K-root/F-root panel has a fixed 14-day reference, collected from 2026-09-24 to 2026-10-08 UTC and frozen since. The probes in South Africa and Japan were replaced on 9 December 2026, so the reference does not describe the present probes there. Both targets share probes and an API, so a change remains network context until outages, routes and maintenance are considered.

### Future observation-time coincidence screen

A separate, versioned [screen](https://matrixwatcher.space/api/research/prospective-multiscale) is frozen before its first eligible day, **2026-09-25 00:00 to 2027-01-23 00:00 UTC**. It does not change the September 24 lag or forecast protocols. It tests 30 seconds, 5 minutes and 15 minutes using only newly recorded collector `observed_at` clocks, counts distinct three-domain episodes and applies Holm adjustment across all three windows. Weekly volcanic reports and context feeds are excluded; earthquakes detected more than 15 minutes after their USGS origin and unverified quantum samples are excluded. This tests coincidences in *observations*, not simultaneous physical causes.

At the endpoint, a domain-day is eligible only when every included stream in that domain has at least 30% usable scheduled polling bins. At least 90 of 120 eligible days are required for a domain; at least three domains and four eligible days per domain/month are needed for a timing comparison. The 2,000 fixed-seed controls rotate each domain's complete within-day event profiles only among its eligible UTC days in the same month. This preserves the within-day bursts and time of day while avoiding control events on whole missing days. No interim p-values are produced. The final report is frozen once written and remains an **exploratory screen**, even if it finds an excess: day-level eligibility does not correct within-day outages, feed publication delays, shared upstream failures or every temporal trend. Independent replication and review of the full source-quality history remain mandatory.

The quantum domain will very probably miss the 90-day mark: it had no usable source from late October to 8 December 2026 and can reach about 72 eligible days at most. The rule stays as it was frozen, and the report will name the domains that were left out.

## Forecast benchmark, method checks and the next study

- **Storm forecast** (`src/analyzers/offline/space_weather_model.py`, [report](https://matrixwatcher.space/api/forecast/space-weather)). A LightGBM model, trained weekly on the stored NOAA readings, gives the chance of Kp 4 and Kp 5 and the expected peak for the next 1-6 hours. It issues a forecast every 30 minutes and scores it once the six hours have passed.
- **Storm forecast benchmark** (`src/analyzers/offline/kp_benchmark.py`, [report](https://matrixwatcher.space/api/research/kp-benchmark)). For 90 days, until 25 March 2027, every storm forecast is compared with NOAA's public Kp forecast and with a frozen rule that sees only the current Kp. Rivals are stored before the outcome is known. The main measure is the mean absolute error of the peak Kp in the next 1-6 hours; no verdict is given before the end date. NOAA overwrites its forecast file, so the job archives each version.
- **Known-link checks** (`control_links.py`, [report](https://matrixwatcher.space/api/research/control-links)). The lag method is run on links that exist: solar wind and Kp, strong earthquakes and aftershocks, geomagnetic storms and cosmic rays. A link with fewer than 20 events on either side is reported as `too_few_events`, which is the case for cosmic rays so far. Cosmic-ray data come from [NMDB](https://www.nmdb.eu) (Oulu neutron monitor, University of Oulu), free for non-commercial use.
- **One-year coincidence study** ([draft protocol](research/protocols/coincidence-v3.md), [status](https://matrixwatcher.space/api/research/coincidence-year)). One main test, a 15-minute window and 365 days. It is a draft: nothing is counted until it is frozen with a future start day.
- **Columnar store** (`src/storage/parquet_store.py`). An hourly job copies the JSONL logs to `store/<stream>/<day>.parquet`. JSONL stays the primary record. A run writes at most ten changed days per stream, so the first runs fill in the past gradually. `parquet_store.history()` returns the mean, minimum and maximum of one column.
- **Site files** (`web/site_files.py`). Pages load scripts, styles and fonts from `/static/site-<version>/`, where the version is a hash of `web/static/site`. The files are read at start, so a change shows only after the web service restarts. Inside that folder use relative addresses.
- **Snapshots** (`src/monitoring/snapshots.py`). Once a minute the public reports are saved and served from `/snapshots/<name>.json`, with `/snapshots/index.json` listing their age. New pages should read these files rather than the API. Cloudflare keeps JSON only when a Cache Rule makes `/snapshots/*` eligible for cache.

### Open predictions, suspects and strange moments

- **Open predictions** (`src/analyzers/offline/open_predictions.py`, [report](https://matrixwatcher.space/api/research/predictions)). Magnetic storms, aftershocks of M6+ earthquakes and large Bitcoin moves are predicted before they happen and scored afterwards, misses included, next to a plain rule. Each prediction holds the hash of the previous one, so a later change is noticed. Rules and coefficients are [fixed](research/protocols/open-predictions-v1.json). Bitcoin's direction is not predicted: a test on past data gave chance level.
- **Suspects**, in the same report. Two links that looked odd in the summer 2026 data get a public case from 24 January 2027. After 300 scored predictions a case is either cleared or marked for replication. A suspect is not evidence.
- **Strange moments** (`moments.py`, [report](https://matrixwatcher.space/api/research/moments)). Unusual events of three or more domains close in time, each with how often such a moment usually happens. They are observations, not evidence.

## Open dataset

The cleaned readings are published every week as [matrix-watcher-multidomain](https://huggingface.co/datasets/amois3/matrix-watcher-multidomain) on Hugging Face under CC BY 4.0: a 5-minute and a 1-hour table of all seven domains, the cleaned anomalies and the daily coverage of every source, from June 2026 on. `ops/export_hf_dataset.py` builds it. Raw logs, settings and keys are never uploaded. The code in this repository is under the [MIT license](LICENSE).

## What to expect

The September 2026 audit repaired a broken cluster-processing path, disconnected news detection, NOAA parser failures, slow scheduling and a quantum fallback that had mislabeled non-ANU randomness. The repaired pipeline gives a better chance of **observing and correctly classifying** events that the earlier implementation could miss. Coverage and explicit gaps make a quiet result easier to interpret. They do not increase the prevalence of real unexplained phenomena.

The December 2026 audit led to a second round of repairs. Logs are read and written by UTC time, the blockchain and quantum feeds work again, Ethereum and Bitcoin each have several providers, detector memory survives a restart, and a value that NOAA marks as missing is a gap, not an anomaly. What this means for the running studies is listed in [research/deviations.md](research/deviations.md).

The global weather stations, six-city model grid, NASA catalogue and RIPE probes broaden what the site can show, but they are context only and **do not raise the live cluster count**. The 30-second window still has limited power when some sources update only every few minutes or publish late. The Observation Atlas and the reports with wider windows expose that limitation. Adding sensors without a predeclared hypothesis, local baselines and controls would mainly add chances for false positives.

Historical production data were not retroactively made complete by fixing the code. The available post-May-2026 anomaly history showed no three-domain 30-second episode in the 2026-09-23 exploratory report; longer-window coincidences did not show a convincing excess after the timing control and correction. This is **inconclusive**, not evidence that no relationship can exist. The site reports current status; consult the dated API reports before interpreting any result.

## Run locally

Python 3.12 or newer is required.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
cp config.example.json config.json
python -m pytest tests -q
python main.py
# In another shell:
python run_pwa.py
```

The site is at `http://localhost:5555/`, the collector's health at `http://localhost:8080/health`. Both listen on this machine only; `MATRIX_WATCHER_WEB_HOST`, `MATRIX_WATCHER_WEB_PORT`, `MATRIX_WATCHER_HEALTH_HOST` and `MATRIX_WATCHER_HEALTH_PORT` change that. The weekly model tests and the storm forecast also need `requirements-ml.txt`. Inspect `/api/coverage` and source access before reading a quiet day as a null result. Production observation logs are not bundled with this repository.

## Run in production

The units in [`ops/systemd/`](ops/systemd/) are user units, all named `matrix-watcher-…`, and expect the project in `~/matrix-watcher`. `ops/install_units.sh` installs or updates them, keeps the previous versions and creates the private settings file `~/.config/matrix-watcher.env` ([example](ops/matrix-watcher.env.example)).

| Unit | What it does |
| --- | --- |
| `main` | Collector and live detection |
| `watchdog` | Web server; restarted when it stops answering |
| `forecast`, `push` | Every two minutes: storm forecast and scoring, notifications |
| `health` | Every ten minutes: feeds, pipeline, reports, disk, backup; reports problems to the webhook |
| `backup` | Daily: compressed logs, settings, models and push keys in `~/matrix-watcher-backup`, optionally to an rclone remote |
| `evidence`, `research` | Daily: coincidence report; observation quality, day coverage, lags, frozen studies and pairwise matrix |
| `studies` | Daily: known-link checks and the one-year study |
| `benchmark` | Every ten minutes: storm forecast against NOAA and the plain rule |
| `predictions` | Every ten minutes: open predictions, suspects and strange moments |
| `snapshots` | Every minute: saved copies of the public reports |
| `store` | Hourly: Parquet copy of the logs |
| `ml` | Weekly: dataset export, model tests, forecast training, publication on Hugging Face when `HF_TOKEN` is set |
| `failure@` | Started when a job fails: reports it to the webhook |

`./status.sh` shows all of it at once. `python -m src.monitoring.data_health --test` sends a test alert. A backup on the same disk does not survive a dead disk, and an alert cannot leave a dead server: set `MATRIX_WATCHER_BACKUP_REMOTE` and `MATRIX_WATCHER_HEARTBEAT_URL` for these two cases.

Log files are named by UTC day. Files written before 25 December 2026 were named by the server's local day; every reader selects records by their own time stamp, so both kinds work.

Before enabling push delivery, install the Python dependencies, run `python -m src.monitoring.web_push init` once from the project directory. `GET /api/push/config` should return `enabled: true`. Keep `logs/push/vapid-private.pem` (mode 0600) stable; rotating it invalidates browser subscriptions. The push dispatcher sends only after a visitor explicitly subscribes. The endpoint report alert is a request for human review, not an automatic finding.

For an offline analysis without overwriting live logs:

```bash
python -m src.analyzers.offline.replay --logs logs --out-dir /tmp/matrix-watcher-replay --dry-run
python -m src.analyzers.offline.evidence --logs logs/anomalies --out /tmp/matrix-watcher-evidence.json --days 120 --iterations 500
python -m src.analyzers.offline.quality_atlas --logs logs --out /tmp/matrix-watcher-quality.json --days 30
python -m src.analyzers.offline.lag_lab --logs logs/anomalies --out /tmp/matrix-watcher-lags.json --days 120 --iterations 500
```

## Changes during the frozen studies

Repairs made while a frozen study is running, and their effect on it, are listed in [research/deviations.md](research/deviations.md).

## Scientific limits

- An empty result is informative only to the extent that source coverage, sampling opportunity and detector sensitivity are known. Public quantum endpoints can fail; other entropy must not be labelled quantum. Wikimedia replay is bounded to ten minutes, and longer gaps are marked incomplete.
- Reporting times differ by source. USGS earthquake origin time and collector detection time are different clocks. The forecast diary uses collector detection time so a late report cannot create a forecast in the past.
- Blockchain aggregate fallbacks do not provide per-block event times or transaction counts. Those values stay unknown and cannot enter block-interval detection; a fresh collector timestamp does not make them a source-timed block observation.
- The new observation-time screen starts with newly timestamped future records. Its daily coverage gate and whole-day timing control reduce known biases but cannot establish physical simultaneity or causation. Its thresholds were fixed before its first eligible day; changing them creates a new version and future start.
- Nearby threshold crossings and repeated polls are not independent experiments. A candidate association needs a frozen definition, matched base rate, independent future episodes, uncertainty, calibration and correction for all tried candidates.
- A future weather anomaly study would need station-specific hour-of-day and seasonal baselines, source-time alignment, consistent physical quantities and multiple-testing controls. The current global station panel makes no anomaly claim.

Matrix Watcher uses transparent detection rules rather than a generative model. Its purpose is to make both unusual observations and failures of observation visible.
