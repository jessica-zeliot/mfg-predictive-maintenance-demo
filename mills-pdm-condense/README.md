# Condense demo: predictive maintenance across two mills

Two paper mills stream bearing vibration data into Condense in two different
formats. Mill A is an enterprise-standard site. Mill B is a newly acquired
Washington mill whose legacy historian uses different tag names, units and
time zone. Condense normalizes both into one bearing-health schema, learns a
baseline per bearing, and raises a warning **45.7 plant hours before** the
Mill B bearing fails.

The sensor data is real: the NASA IMS bearing run-to-failure dataset,
replayed in compressed time (default 1 plant hour = 10 s, so the run from
hour 90 to failure takes about 12 minutes, and then starts over).

```
replay (input connector) ──► mills.raw ──► normalize (transform) ──► mills.bearings ─┬─► alert (transform) ──► mills.alerts ─┐
  Mill A: ent.vibration.v3, g, epoch ms                                                │                                        ├─► dashboard (output connector)
  Mill B: historian tags, m/s², PST                                                    └────────────────────────────────────────┘
```

## What the audience sees

| Plant hour | Wall clock (default speed) | Event |
|---|---|---|
| 90 | 0:00 | Replay starts; both mills learning baselines |
| ~94 | 0:40 | All 8 bearings OK |
| 118 | 4:40 | **Mill B bearing 1 WARNING** (1.92× baseline, sustained 1 h) |
| 129–138 | | Vibration dips back toward normal for a while (a real effect in this dataset); the warning stays latched |
| 161 | 11:50 | Mill B bearing 1 CRITICAL (2.57×); neighbours on the same shaft start to rise |
| 163.7 | 12:15 | Signal lost: bearing failed, line down. Board freezes lead time at **45.7 h** |

Mill A stays green the whole run (peak 1.24× baseline, below the 1.5× warning).

## Build it in Condense

One repository, one image: the `APP` env var picks the role (see `main.py`).
Publish three applications, one per Condense type.

### 1. Push to GitHub

Put this folder at the root of a GitHub repository (branch `main`).
`env_variables.json` at the root declares every ENV, so Condense shows them
in the deployment form.

### 2. Create and publish the three applications

For each row: **Applications → Create Application**, connect GitHub, pick the
repository and `main`, fill **Application Info**, then **Develop Application
→ Build Application → Publish Application**.

| Application name | Publish as | Notes |
|---|---|---|
| `mills-pdm-replay` | Input Connector | |
| `mills-pdm-transform` | Transform | |
| `mills-pdm-dashboard` | Output Connector | Turn on **Expose HTTP(s) Server**, port 8080, in the IDE before publishing |

### 3. Deploy the pipeline

Every deployment needs `APP` plus the workspace Kafka settings
`KAFKA_BROKERS`, `KAFKA_USERNAME`, `KAFKA_PASSWORD` (SCRAM-SHA-512 over
SASL_PLAINTEXT unless `KAFKA_SECURITY_PROTOCOL` / `KAFKA_SASL_MECHANISM` say
otherwise). An ENV left empty falls back to its default.

| Order | Deployment | ENVs |
|---|---|---|
| 1 | Input: Connectors → Custom → `mills-pdm-replay` | `APP=replay`, `OUTPUT_TOPIC=mills.raw` |
| 2 | Transform: Add Transform → Custom → `mills-pdm-transform` | `APP=normalize`, `INPUT_TOPIC=mills.raw`, `OUTPUT_TOPIC=mills.bearings` |
| 3 | Transform: Add Transform → Custom → `mills-pdm-transform` again | `APP=alert`, `INPUT_TOPIC=mills.bearings`, `OUTPUT_TOPIC=mills.alerts` (rule defaults: group by `asset_key`, `health_ratio > 1.5`) |
| 4 | Output: Connectors → Custom → `mills-pdm-dashboard` | `APP=dashboard` |

The alert step is the same transform application as normalize, deployed a
second time with `APP=alert`; no new application is needed. It raises an
alert per bearing when the rule holds, clears it when the value drops back,
and closes it as `signal_lost` when the bearing fails. Change the rule with
`ALERT_FIELD`, `ALERT_THRESHOLD`, `ALERT_DURATION_S` and `ALERT_GROUP_BY`.
Open the dashboard at the Ingress Path Condense shows for the output connector.

The dashboard joins the stream live. To show the whole story, open it, then
restart the replay deployment: the warning comes about 4.5 minutes in and
the failure about 12 minutes in.

### Settings worth knowing

| ENV | Role | Default | What it does |
|---|---|---|---|
| `START_HOUR` | replay | 90 | plant hour to start from; 110 gets to the warning in under 1.5 minutes |
| `SECONDS_PER_PLANT_HOUR` | replay | 10 | replay speed; set `REPLAY_SECONDS_PER_PLANT_HOUR` on the dashboard to match |
| `WARN_RATIO`, `CRIT_RATIO` | normalize | 1.5, 2.5 | health thresholds, × the bearing's baseline |
| `ALERT_THRESHOLD`, `ALERT_DURATION_S` | alert | 1.5, 0 | alert rule on `ALERT_FIELD` (`health_ratio`) |
| `UNPLANNED_OUTAGE_H`, `PLANNED_SWAP_H` | dashboard | 36, 6 | assumptions behind the downtime-avoided estimate |

The dashboard can also take records from a Condense HTTPS output connector
(`POST <ingress>/ingest/bearings` and `/ingest/alerts`) if you would rather
not give it Kafka credentials.

## Normalized record (mills.bearings)

```json
{"site":"MILL-B","asset":"WA01/PM5/DRYER/BRG_01_DE","bearing":1,"ts":1797048000000,
 "rms_g":0.149,"peak_g":0.81,"kurtosis":4.9,"signal_ok":true,
 "site_name":"Mill B","site_detail":"Washington mill (newly acquired)","line":"PM5 dryer section",
 "asset_key":"MILL-B|WA01/PM5/DRYER/BRG_01_DE","asset_label":"Mill B · bearing 1",
 "baseline_rms_g":0.0776,"rms_ratio":1.92,"health_ratio":1.924,"state":"WARNING",
 "src_format":"historian tags (m/s², local PST)","raw":{...original payload...}}
```

`health_ratio` is the lowest RMS ÷ baseline over the last 60 plant minutes,
so a single spike can't raise an alarm. The baseline is the median of each
bearing's first 24 readings after the replay starts.

## Data

NASA IMS Bearings dataset, Center for Intelligent Maintenance Systems,
University of Cincinnati, via the NASA Prognostics Data Repository
(data.nasa.gov/dataset/ims-bearings). 20 kHz accelerometer snapshots, one
second every 10 minutes, 2000 RPM, 6000 lb radial load.

* `replay/data/mill_b_ims_test2.csv`: test 2, all 984 snapshots (Feb 12–19
  2004). Bearing 1 fails with an outer-race defect.
* `replay/data/mill_a_ims_test1.csv`: test 1, first 657 snapshots, x-axis
  channel per bearing, re-timed to a steady 15-minute cadence (the original
  test had pauses of up to several days). All bearings healthy in this span.

Each CSV holds per-snapshot RMS, peak and kurtosis computed from the raw
20,480-sample waveform. Site names, asset tags and the downtime-avoided
estimate (36 h unplanned outage vs 6 h planned swap, set with
`UNPLANNED_OUTAGE_H` and `PLANNED_SWAP_H`) are illustrative.
