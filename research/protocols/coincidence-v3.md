# Coincidence study v3: draft protocol

**Status: draft. The study has not started and counts nothing.** The rules the code reads are in
[`coincidence-v3.json`](coincidence-v3.json). This page explains them and is the text to register on OSF.

## Question

Do unusual events in three or more separate domains fall within 15 minutes of each other more often than
chance allows?

## What is fixed in advance

| Item | Rule |
| --- | --- |
| Length | 365 full UTC days, starting on a day fixed when the protocol is frozen |
| Main test | One: the number of three-domain episodes in a 15-minute window, one-sided, alpha 0.05 |
| Described only | The 5-minute and 30-second windows. They cannot make the study positive |
| Clock | `observed_at`, the moment the collector saw the event. Earthquakes: the origin time from USGS |
| Excluded | Weekly volcano reports, context feeds, unverified quantum samples, zero-rate Wikipedia dropouts, earthquakes reported more than a day after their origin |
| Usable day | Every source of the domain filled at least 50% of its polling intervals |
| Domain enters the test | At least 274 usable days of 365. At least three domains are needed |
| Control | 5,000 rotations of whole days, separately for each domain, among its usable days of the same month and the same kind (working day or weekend) |
| Interim looks | None. Until the end the report shows only the number of elapsed days |
| Changes | A change of the rules, or of the detection and counting code, is listed in every report |

A positive result would be an excess that needs replication on new data. It would not show a cause.
A negative result would mean that no excess of the size below was seen.

## Why one year and 15 minutes

The chance of detection was measured by planting extra coincidences into years built from real days of the
public dataset (11 August to 8 December 2026). Each domain's days were drawn independently. The full
table is in [`coincidence-v3-power.json`](coincidence-v3-power.json).

| Real excess over chance | 120 days, 15 min | 365 days, 15 min |
| --- | --- | --- |
| none (false alarm) | 5% | 2% |
| 1.25 times | 30% | 67% |
| 1.3 times | not run | 79% |
| 1.5 times | 81% | 100% |

With a 5-minute window a year detects a 1.5-fold excess only about half of the time (54%). Each figure comes
from 300 simulated periods, so it can be off by about 5 points.

The estimate assumes that anomalies stay as frequent as in that period and that no usable days are lost.

## Differences from the study that ends on 23 January 2027

- One main test instead of three with a correction.
- 365 days instead of 120.
- Earthquakes count at their own time. USGS reports them about 22 minutes later (median), so the earlier
  study, which uses the time of observation and a limit of 15 minutes, keeps only about one in ten.
- The control keeps working days and weekends apart.
- A rotation may also leave a domain in place, so that the real alignment is one of the possible ones.
- Results are tied to fingerprints of the rules and the code.

The earlier study is not changed by this one, and its data are not reused here.

## Starting the study

1. Publish and review the endpoint reports of the current studies.
2. Settle the detection code. It cannot change during the year without being listed as a deviation.
3. Freeze: `python -m src.analyzers.offline.coincidence_year freeze --start YYYY-MM-DD`, then commit the file.
4. Register this text and the frozen file on OSF before the start day and put the link in `registration_url`.
