"""A simulated fashion store. All data is synthetic and no real person is described.

STEP 1a of the pipeline: invent events.
    in:    catalog.py (the store) and the scenarios a visitor started
    out:   Python dictionaries, one per event, with exactly the fields of the three topics
    used by producer.py (live) and generate_data.py (files)

Patterns placed in the data on purpose, so that the analytics have something to find:
  * garment popularity is very uneven (Zipf), like real shop traffic
  * a few garments slowly become popular while others fade
  * crowded zones build up CO2, and stale air lowers the purchase rate
  * every tenth garment fits badly: it is tried on as often as others but rarely bought
  * structured garments are returned about twice as often
  * about 3 % of events arrive up to 10 s late and 0.2 % arrive one to two minutes late
"""
import math
from datetime import datetime, timezone

import numpy as np

import catalog as c

ZIPF_EXPONENT = 1.05
BLOCK = 100_000  # random garments are drawn in blocks, because drawing them one by one is slow


def iso(seconds: float) -> str:
    """1797671730.0 -> 2026-12-19T09:15:30.000Z"""
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Store:
    """The state of the store: how full each zone is, how stale its air, how excited each wearer.

    The same seed always gives the same events."""

    def __init__(self, seed: int):
        self.rng = np.random.default_rng(seed)
        # Part of every event ID, so that two runs never create the same ID.
        self.run = f"{self.rng.integers(16**8):08x}"
        self.counter = 0
        self.garments = c.garment_ids()
        self.zones = list(c.ZONES)
        # Zipf: the garment on place k gets a share of 1 / k^1.05 of the attention.
        weights = 1.0 / np.arange(1, c.GARMENTS + 1) ** ZIPF_EXPONENT
        self.cumulative = np.cumsum(weights / weights.sum())
        self.block = np.empty(0, dtype=np.int64)
        self.occupancy = {z: 0.45 * v["capacity"] for z, v in c.ZONES.items()}
        self.co2 = {z: 650.0 for z in self.zones}
        self.arousal = {d["_id"]: 0.1 for d in c.device_documents()}
        self.devices = c.device_documents()

    # ------------------------------------------------------------ slow changes, once a second

    def step(self, now: float, scenarios: dict) -> None:
        """Moves occupancy, CO2 and activation a small way towards their target values."""
        for i, zone in enumerate(self.zones):
            capacity = c.ZONES[zone]["capacity"]
            # People come and go in slow waves. The "surge" scenario fills the zone.
            wave = 0.45 + 0.30 * math.sin(now / 240 + i * 1.1)
            target = capacity * (1.15 if self.active(scenarios, "surge", zone, now) else wave)
            self.occupancy[zone] += 0.15 * (target - self.occupancy[zone]) + self.noise(0.6)
            self.occupancy[zone] = float(np.clip(self.occupancy[zone], 0, capacity * 1.25))
            # CO2 follows the number of people, but slowly, as in a real room.
            air = 430 + 850 * self.occupancy[zone] / capacity
            self.co2[zone] += 0.06 * (air - self.co2[zone])
        for i, device in enumerate(self.arousal):
            calm = 0.22 + 0.20 * math.sin(now / 90 + i * 0.9)
            target = 0.95 if self.active(scenarios, "activation", device, now) else calm
            self.arousal[device] += 0.25 * (target - self.arousal[device])

    def noise(self, size: float) -> float:
        """A small random error, as every real sensor has one."""
        return float(self.rng.normal(0, size))

    @staticmethod
    def active(scenarios: dict, kind: str, target: str, now: float) -> bool:
        """Did a visitor start this scenario for this target less than a minute ago?"""
        s = scenarios.get(kind) or {}
        return s.get("target") == target and now < s.get("until", 0)

    # ------------------------------------------------------------ events

    def fashion(self, n: int, now: float, scenarios: dict, spread: float = 0.05) -> list[dict]:
        """n events whose timestamps fall in the last `spread` seconds."""
        rng = self.rng
        if n == 0:
            return []
        # Which garments? Popular ones are drawn much more often than others.
        if len(self.block) < n:
            self.block = np.searchsorted(self.cumulative, rng.random(max(BLOCK, n)))
        ranks, self.block = self.block[:n], self.block[n:]
        # Popularity drifts: every two minutes the ranking moves on by three garments.
        index = (np.minimum(ranks, c.GARMENTS - 1) + 3 * int(now // 120)) % c.GARMENTS

        # The "viral garment" scenario sends 15 % of all events to one garment.
        trend = scenarios.get("trend") or {}
        if now < trend.get("until", 0):
            index = np.where(rng.random(n) < 0.15, int(trend["target"].rsplit("_", 1)[1]), index)

        # In which zone? Fuller zones produce more events.
        crowd = np.array([c.ZONES[z]["popularity"] * self.occupancy[z] / c.ZONES[z]["capacity"] for z in self.zones])
        zone_index = rng.choice(len(self.zones), n, p=crowd / crowd.sum())
        co2 = np.array([self.co2[z] for z in self.zones])[zone_index]
        # Purchase probability falls from 6 % in fresh air to 3 % in stale air.
        buy = np.clip(0.06 - 0.03 * (co2 - 600) / 500, 0.03, 0.06)
        buy = np.where(index % 10 == 3, buy / 4, buy)  # bad fit
        # Structured garments are returned more often.
        style_index = (index // len(c.COLORS)) % len(c.STYLES)
        give_back = np.where(style_index == 1, 0.012, 0.006)
        # What happens? 3 = purchase, 4 = return, 2 = fitting room, 1 = RFID touch, 0 = view
        # (the positions in catalog.EVENT_TYPES).
        u = rng.random(n)
        kinds = np.select([u < buy, u < buy + give_back, u < 0.19, u < 0.44], [3, 4, 2, 1], 0)

        customers = rng.integers(0, c.CUSTOMERS, n)
        # Most people like the colour and the style of the garment in their hands.
        own_color, own_style = rng.random(n) < 0.7, rng.random(n) < 0.7
        colors = np.where(own_color, index % len(c.COLORS), rng.integers(0, len(c.COLORS), n))
        styles = np.where(own_style, style_index, rng.integers(0, len(c.STYLES), n))
        # Some events arrive late: their timestamp lies further in the past.
        late = rng.random(n)
        delay = np.where(late < 0.002, rng.uniform(60, 120, n), np.where(late < 0.032, rng.uniform(1, 10, n), 0))
        times = now - rng.uniform(0, spread, n) - delay

        events = []
        for i in range(n):
            self.counter += 1
            events.append({
                "event_id": f"evt_{self.run}_{self.counter}",
                "timestamp": iso(times[i]),
                "customer_id": f"cust_{customers[i]}",
                "garment_id": self.garments[index[i]],
                "event_type": c.EVENT_TYPES[kinds[i]],
                "color_pref": c.COLORS[colors[i]],
                "style_pref": c.STYLES[styles[i]],
                "zone_id": self.zones[zone_index[i]],
            })
        return events

    def environment(self, now: float) -> list[dict]:
        """One reading per sensor."""
        out = []
        for zone in self.zones:
            share = self.occupancy[zone] / c.ZONES[zone]["capacity"]
            for s in range(c.SENSORS_PER_ZONE):
                out.append({
                    "sensor_id": f"sns_{zone}_{s + 1}",
                    "timestamp": iso(now),
                    "zone_id": zone,
                    "light_lux": round(c.ZONES[zone]["light"] * (1 + 0.1 * math.sin(now / 300)) + self.noise(12), 1),
                    "temperature_c": round(20.5 + 4.5 * share + self.noise(0.15), 2),
                    "humidity_pct": round(42 + 12 * share + self.noise(0.8), 1),
                    "noise_db": round(46 + 28 * share + self.noise(1.5), 1),
                    "co2_ppm": round(self.co2[zone] + self.noise(8), 1),
                    "occupancy": max(0, int(round(self.occupancy[zone] + self.noise(0.8)))),
                })
        return out

    def wearable(self, now: float) -> list[dict]:
        """One reading per device."""
        out = []
        for d in self.devices:
            base, a = d["baseline"], self.arousal[d["_id"]]
            out.append({
                "device_id": d["_id"],
                "timestamp": iso(now),
                "heart_rate_bpm": round(base["hr"] + 40 * a + self.noise(1.5), 1),
                "hrv_ms": round(max(8, base["hrv"] - 30 * a + self.noise(2)), 1),
                "movement_accel": round(abs(0.15 + 0.2 * a + self.noise(0.05)), 3),
                "eda_us": round(max(0.1, base["eda"] + 6 * a + self.noise(0.15)), 2),
                "skin_temp_c": round(33.2 - 0.6 * a + self.noise(0.05), 2),
            })
        return out
