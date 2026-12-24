import random
import uuid
from datetime import datetime, timezone


def generate_event():
    return {
        "event_id": str(uuid.uuid4()),
        "device_id": f"sensor_{random.randint(1, 10)}",
        "temperature": round(random.uniform(20, 100), 2),
        "pressure": round(random.uniform(1, 50), 2),
        "timestamp": datetime.now(timezone.utc).isoformat()
    }