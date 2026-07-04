"""
Dispatchers: how the fog node ships processed batches to the backend.

  LocalDispatcher : prints/logs batches (week-1 development mode)
  AwsIotDispatcher: publishes over MQTT/TLS to AWS IoT Core (week 2+)

Both share SqliteBuffer for fault tolerance: if dispatch fails the batch is
persisted locally and re-sent in order once the backend is reachable again
(store-and-forward). This is the fog layer's resilience mechanism.
"""

import json
import os
import sqlite3
import time


class SqliteBuffer:
    """Durable FIFO queue of undelivered batches."""

    def __init__(self, path: str):
        if os.path.dirname(path):
            os.makedirs(os.path.dirname(path), exist_ok=True)
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS buffer ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT, ts REAL)")
        self.conn.commit()

    def put(self, payload: str):
        self.conn.execute("INSERT INTO buffer (payload, ts) VALUES (?, ?)",
                          (payload, time.time()))
        self.conn.commit()

    def peek_oldest(self):
        row = self.conn.execute(
            "SELECT id, payload FROM buffer ORDER BY id LIMIT 1").fetchone()
        return row  # (id, payload) or None

    def delete(self, row_id: int):
        self.conn.execute("DELETE FROM buffer WHERE id = ?", (row_id,))
        self.conn.commit()

    def size(self) -> int:
        return self.conn.execute("SELECT COUNT(*) FROM buffer").fetchone()[0]


class BaseDispatcher:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.buffer = SqliteBuffer(cfg["fog"]["buffer_db"])

    def _send(self, payload: str) -> bool:
        raise NotImplementedError

    def dispatch(self, batch: dict):
        """Try to send; on failure buffer locally. Always drain buffer first
        so ordering is preserved after an outage."""
        payload = json.dumps(batch)
        self.drain()
        if self.buffer.size() > 0 or not self._send(payload):
            self.buffer.put(payload)
            print(f"[dispatcher] backend unreachable — buffered "
                  f"(queue={self.buffer.size()})")

    def drain(self):
        """Re-send buffered batches in FIFO order until one fails."""
        while (row := self.buffer.peek_oldest()) is not None:
            row_id, payload = row
            if not self._send(payload):
                return
            self.buffer.delete(row_id)
            print(f"[dispatcher] replayed buffered batch "
                  f"(queue={self.buffer.size()})")


class LocalDispatcher(BaseDispatcher):
    """Development mode: 'send' = print summary. Simulate outages by
    creating a file named OUTAGE next to the fog node."""

    def _send(self, payload: str) -> bool:
        if os.path.exists("OUTAGE"):          # manual outage switch for demos
            return False
        b = json.loads(payload)
        kinds = {}
        for r in b["records"]:
            kinds[r["type"]] = kinds.get(r["type"], 0) + 1
        print(f"[dispatch->local] batch #{b['batch_id']} "
              f"{len(b['records'])} records {kinds} "
              f"anomalies={sum(r.get('anomaly', False) for r in b['records'])}")
        return True


class AwsIotDispatcher(BaseDispatcher):
    """Publish batches to AWS IoT Core over MQTT/TLS with X.509 certs.
    Protocol translation: local plaintext MQTT -> TLS MQTT (port 8883)."""

    def __init__(self, cfg: dict):
        super().__init__(cfg)
        import paho.mqtt.client as mqtt
        a = cfg["aws"]
        self.topic = a["topic"]
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                                  client_id="fog-node-1")
        self.client.tls_set(ca_certs=a["ca"], certfile=a["cert"], keyfile=a["key"])
        self.client.connect(a["endpoint"], a["port"])
        self.client.loop_start()

    def _send(self, payload: str) -> bool:
        info = self.client.publish(self.topic, payload, qos=1)
        try:
            info.wait_for_publish(timeout=5)
            return info.is_published()
        except (ValueError, RuntimeError):
            return False


def make_dispatcher(cfg: dict) -> BaseDispatcher:
    return AwsIotDispatcher(cfg) if cfg["fog"]["dispatcher"] == "aws" \
        else LocalDispatcher(cfg)
