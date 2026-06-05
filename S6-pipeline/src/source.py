import queue
import threading
import time
import logging

logger = logging.getLogger(__name__)

class EventSource:
    def __init__(self, events_json: list[dict], q: queue.Queue,
                 delay: float = 0.5):
        self.events = events_json
        self.queue = q
        self.delay = delay
        logger.info(f"EventSource initialized with {len(events_json)} events, delay={delay}s")

    def run(self):
        logger.info("EventSource run method started")
        for i, raw in enumerate(self.events):
            self.queue.put(raw)
            logger.info(f"Source: emitted {raw['event_id']} ({i+1}/{len(self.events)})")
            time.sleep(self.delay)
        self.queue.put(None)
        logger.info("Source: stream ended (sentinel sent)")

    def start(self) -> threading.Thread:
        t = threading.Thread(target=self.run, daemon=True, name="source")
        t.start()
        logger.info("EventSource thread started")
        return t
