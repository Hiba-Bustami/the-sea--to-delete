"""Names and fixed facts about the simulated store. Used by the generator and by setup.

BEFORE STEP 1. Change this file to change the store: colours, styles, zones, number of garments.
"""
import numpy as np

COLORS = ["blue", "purple", "blue-purple", "teal", "silver", "white", "black", "rose"]
STYLES = ["flowing", "structured", "minimal", "layered", "evening", "casual"]
EVENT_TYPES = ["product_view", "rfid_interaction", "fitting_room_activity", "purchase", "return"]

# capacity: people; popularity: share of customers who go there; light: usual lux
ZONES = {
    "entrance":      {"capacity": 60, "popularity": 0.18, "light": 750},
    "atrium":        {"capacity": 90, "popularity": 0.24, "light": 620},
    "runway":        {"capacity": 80, "popularity": 0.18, "light": 480},
    "fitting_rooms": {"capacity": 30, "popularity": 0.17, "light": 420},
    "gallery":       {"capacity": 50, "popularity": 0.13, "light": 300},
    "lounge":        {"capacity": 40, "popularity": 0.10, "light": 220},
}
GARMENTS = 200_000
CUSTOMERS = 50_000
SENSORS_PER_ZONE = 4
DEVICES = 12


# 200,000 IDs such as grm_blue_000008. The number also decides colour, style and price.
def garment_ids() -> np.ndarray:
    return np.array([f"grm_{COLORS[i % len(COLORS)]}_{i:06d}" for i in range(GARMENTS)], dtype=object)


def garment_documents():
    for i, garment_id in enumerate(garment_ids()):
        yield {"_id": garment_id, "color": COLORS[i % len(COLORS)],
               "style": STYLES[(i // len(COLORS)) % len(STYLES)], "price": 40 + (i * 37) % 460}


# One wearable per responsive garment, with the resting values of its wearer.
def device_documents() -> list[dict]:
    zones = list(ZONES)
    ids = garment_ids()
    return [{"_id": f"dev_{n + 1:02d}", "garment_id": ids[n * 9], "zone_id": zones[n % len(zones)],
             "baseline": {"hr": 64 + (n * 5) % 17, "hrv": 48 + (n * 7) % 19, "eda": round(2.2 + 0.3 * n, 1)}}
            for n in range(DEVICES)]


def zone_documents() -> list[dict]:
    return [{"_id": z, "capacity": v["capacity"]} for z, v in ZONES.items()]
