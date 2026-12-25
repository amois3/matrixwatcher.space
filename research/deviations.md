# Changes made while the frozen studies were running

Three studies use future data: the lag screen and the forecast audit (2026-09-24 to 2027-01-22 UTC) and the observation-time coincidence screen (2026-09-25 to 2027-01-23 UTC). Their tests, windows, thresholds, seeds and coverage rules are unchanged. One rule on sources was widened: since 9 December the lag screen and the coincidence screen accept a second quantum device. The software around them was repaired. This page lists every change that can influence what the studies see.

## 2026-12-09: rotation of the timing control (lag screen)

Commit `59347df` changed `shifted_days`: target days are now rotated within the observed part of a month instead of the whole calendar month. For complete months the two are the same. The study starts on 24 September and ends on 21 January, so its first and last months differ. The endpoint report contains both versions: the current one and the original as `analysis_original_calendar_month_null`. The original version is the one that was frozen.

## 2026-12-09: other changes of the same commit

Added to this page on 2026-12-26. The changes were made on 9 December and had not been listed here.

| Change | Effect on the studies |
| --- | --- |
| Quantum samples come from LFDR (ID Quantique hardware) instead of ANU, whose free endpoint had stopped answering in October. When the studies were frozen, their code accepted ANU samples only. The lag screen and the coincidence screen now accept both devices. The forecast audit still accepts ANU only. | Quantum days from 9 December on come from another device and can count. Without the change there would be none after October. The coincidence screen will very probably leave the quantum domain out anyway, because it cannot reach 90 eligible days. |
| The memory of fast streams covers the full seven days. A limit of 5,000 points had shortened it to about 2.8 hours for prices read every two seconds. | Price anomalies before and after 9 December are measured against baselines of different length. |
| Wikipedia readings without a single human edit in 30 seconds or more, and incomplete readings, no longer produce anomalies. The lag screen also drops old anomalies of this kind. | Fewer false drops in human activity. |
| A blockchain total without a block time no longer gets the time of collection as its block time. | Such readings are partial and cannot produce an anomaly. |
| Readings that arrive while the event loop is between two turns are queued instead of dropped. | Fewer lost readings. |

## 2026-12-25: repairs after the full audit

| Change | Effect on the studies |
| --- | --- |
| Records are selected by their own UTC time. Log files used to be named by the server's local day (UTC+2 or +3) and read as UTC days, so the last two or three hours of the newest day were missed. | More complete days. Applies to the whole period, because old files are read by record time too. |
| Ethereum and Bitcoin have several providers each. Since about 20 December the only Ethereum source had stopped giving block times, and no blockchain reading was complete. | Blockchain days from about 20 December until this version was deployed stay incomplete. They are not filled in. The domain still needs 90 eligible days of 120. |
| The live quantum detector works again. A field with the device name was overwritten by the sensor name, and every live quantum event was dropped. | Quantum detections exist only from the deployment on. The earlier absence of quantum anomalies says nothing. |
| The quantum source is LFDR; the forecast audit accepts ANU samples only, as frozen. | The quantum rules of the forecast audit issue no forecasts while LFDR is used. They will be reported as not executed. The rule was not changed. |
| News: after a restart or an outage of more than the allowed gap, headlines that already exist are a baseline, not new. | Fewer false news bursts after restarts. |
| Earthquakes: only events of type `earthquake` are used. | Explosions and ice quakes no longer count. |
| Volcanoes: a feed that cannot be read is a failed reading, not zero volcanoes. | Gaps are visible as gaps. |
| Weather: the configured place is never replaced by the server's own location. | A failed lookup is a gap. |
| Prices: a second Binance host with the same market data is used when the first one refuses. | Fewer gaps. On 25 December from 14:20 to 17:18 UTC the slower second host stayed in use and about a quarter of the price readings is missing. Since the correction the first host is tried again after five minutes. |
| Detector memory (rolling windows and the state of running events) survives a restart. | No blind period after a restart, and an event that is still going on is not reported twice. |
| The scheduler waits for a free slot instead of skipping a poll. | Fewer missing polls. |
| The storm forecast record is no longer cut to the newest 2,000 entries, and each entry names its model version. | Does not belong to a frozen study. Older entries that were already cut are lost. |
| Solar wind: the value -9999, which NOAA writes where it has no measurement, is a gap (2026-12-25, second repair). | None on stored study data up to 8 December: such values were recorded 32 times in July and August only. Prevents false solar wind anomalies. |

The coverage report also shows single missing NOAA products. This is display only and does not enter the eligibility rule.

## Known and deliberately left alone until 23 January 2027

These are weaknesses of the frozen detectors or rules. Repairing them now would change what the studies measure.

- The X-ray flare rule uses the 24-hour peak, so one flare keeps the condition true for a day and a second flare within that day is not a new event.
- The quantum randomness score reacts weakly to a real change in the device.
- An earthquake enters the 30-second cluster window by its time of detection, which can be minutes after the shock.
- The thresholds of the adaptive detectors were not calibrated per stream.
- The forecast audit scores episodes that can overlap.
