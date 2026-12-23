# Events and storage

## 1. Events in Kafka

Messages are JSON. `timestamp` is the event time in UTC, ISO 8601.

| Topic | Partitions | Key | Why this key |
|---|---|---|---|
| `fashion_events` | 6 | `garment_id` | 200,000 possible values spread the load. All events of one garment stay in order. |
| `environment_events` | 3 | `zone_id` | Readings of one zone stay together, and the zone is what the windows group by. |
| `wearable_events` | 3 | `device_id` | A wearer's signal must stay in order. |

One popular garment sends all its events to one partition, so partitions are not equally full.
At our rates one partition is far from its limit. If that changed, a key of
`garment_id` plus a random suffix would spread the load. The sketches would still merge correctly.

```json
{"event_id": "evt_16d92688_1", "timestamp": "2026-12-19T09:00:00.204Z", "customer_id": "cust_38697",
 "garment_id": "grm_white_147797", "event_type": "product_view", "color_pref": "teal",
 "style_pref": "flowing", "zone_id": "gallery"}

{"sensor_id": "sns_entrance_1", "timestamp": "2026-12-19T09:00:01.000Z", "zone_id": "entrance",
 "light_lux": 747.0, "temperature_c": 22.56, "humidity_pct": 47.8, "noise_db": 60.2,
 "co2_ppm": 674.3, "occupancy": 27}

{"device_id": "dev_01", "timestamp": "2026-12-19T09:00:00.500Z", "heart_rate_bpm": 65.8,
 "hrv_ms": 43.0, "movement_accel": 0.193, "eda_us": 2.53, "skin_temp_c": 33.19}
```

`event_type` is one of `product_view`, `rfid_interaction`, `fitting_room_activity`, `purchase`, `return`.
`zone_id` in `fashion_events` was added to the original plan. Without it the interior could not
react to fashion activity in its own zone.

## 2. MongoDB, database `sea_within`

There are four kinds of collections.

### Raw history: what happened

| Collection | `_id` | Indexes | Kept for |
|---|---|---|---|
| `fashion_events` | `event_id` | `{ts}`, `{garment_id, ts}` | 6 hours |
| `environment_events` | `sensor_id\|time` | `{ts}` | 6 hours |
| `wearable_events` | `device_id\|time` | `{ts}` | 6 hours |

One document per event. Spark SQL and the accuracy check read these. MongoDB deletes old events
itself through the TTL index on `ts`. `RAW_RETENTION_HOURS` changes the period.

### Live results: what is happening

| Collection | One document per | `_id` | Index used to read it |
|---|---|---|---|
| `fashion_trends` | 60 s window | window start | `{window_start}` |
| `window_sketches` | full minute | window start | `{window_start}` |
| `space_conditions` | zone and 30 s window | `zone\|start` | `{zone_id, window_start: -1}` |
| `activation_states` | device and 30 s window | `device\|start` | `{device_id, window_start: -1}` |
| `design_commands` | garment or zone, current state only | `garment:dev_01` | `_id` |
| `command_history` | change of state | generated | `{issued_at: -1}` |
| `batch_insights` | Spark SQL question | question name | `_id` |

```json
{"_id": 1797968620000,
 "window_start": "2026-12-22T19:43:40Z", "window_end": "2026-12-22T19:44:40Z",
 "total_events": 33497, "unique_customers": 24272,
 "top_garments": [{"name": "grm_white_149213", "count": 2004}, "... 10 in total"],
 "event_types":  [{"name": "product_view", "count": 18952}, "..."],
 "colors": ["..."], "styles": ["..."],
 "zones": [{"zone_id": "atrium", "events": 11642, "fitting_room": 1740}, "..."],
 "sketch": {"epsilon": 0.001, "delta": 0.01, "width": 2719, "depth": 5, "bytes": 108760},
 "last_event": "2026-12-22T19:44:13Z", "updated_at": "2026-12-22T19:44:14Z"}
```

One command, as the interface and a light controller read it. `state` decides whether a change is
copied to `command_history`, where `previous_state` is added.

```json
{"_id": "garment:dev_02", "kind": "garment", "target_id": "dev_02", "subject_id": "grm_purple_000009",
 "state": "bright_purple",
 "output": {"level": "bright_purple", "color": "#B04DFF", "led_brightness": 98,
            "pattern": "pulse_bloom", "activation": 0.88535},
 "reason": "Activation 0.89 with thresholds 0.35 and 0.65",
 "issued_at": "2026-12-23T15:30:25.542Z", "reaction_ms": 2015}
```

The four window collections (`fashion_trends`, `window_sketches`, `space_conditions`,
`activation_states`) are deleted after 7 days by a TTL index on `window_start`.

### Reference data: what rarely changes

`garments` (200,000: style, colour, price), `devices` (wearer's garment, zone and resting values),
`zones` (capacity).

### Operation

`control` (the visitor's settings and scenarios), `pipeline_metrics` (each micro-batch, index
`{query, ts: -1}`, kept for 1 day), `sketch_audits` (sketch against exact counts, index
`{window_start: -1}`, kept for 7 days).

## 3. Embedded or referenced?

| Data | Choice | Reason |
|---|---|---|
| Rankings, colours, styles, zones in a trend window | embedded | Read together, written together, and limited in size (10, 8, 6 and 6 items). One read fills five charts. |
| Average, minimum and maximum of six measures in a space window | embedded | Same reason. |
| A wearer's resting values in `devices` | embedded | They belong to one device and are never read alone. |
| Garment details | referenced by `garment_id` | Copying style and price into millions of events costs space, and a price change would mean rewriting history. |
| The sketch itself | separate document with the same `_id` | It is about 106 KB. The interface reads trends every 1.5 seconds and never needs it. |
| Events of a window | not embedded | The number has no limit, and a MongoDB document may not exceed 16 MB. |

## 4. No double counting

Spark may repeat a micro-batch after a failure. Every document therefore has an `_id` that follows
from its content, and Spark writes with replace-or-insert. Writing the same batch twice gives the
same result. One exception: `command_history` could show one change twice.
