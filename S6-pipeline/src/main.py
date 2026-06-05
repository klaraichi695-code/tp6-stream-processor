import queue
import time
import json
import logging
import pathlib
import sys

from src.events import Event
from src.source import EventSource
from src.processor import StreamProcessor
from src.checkpoint import save_checkpoint, load_checkpoint
from src.sink import export_aggregates_csv, export_json, generate_run_report
from src.metrics import Metrics

WINDOW_SIZE = 60
ALLOWED_LATENESS = 120
CHECKPOINT_INTERVAL = 10
QUEUE_MAXSIZE = 50
WATERMARK_MARGIN = 5.0
EVENTS_FILE = "data/events.json"
CHECKPOINT_PATH = "checkpoints/state.json"

# Configuration des logs pour afficher dans la console ET dans le fichier
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),  # Affiche dans la console
        logging.FileHandler("logs/pipeline.log", encoding="utf-8")  # Ecrit dans le fichier
    ]
)
logger = logging.getLogger("main")

def main():
    
    logger.info("STARTING STREAM PROCESSOR IOT")
    
    
    # Creation des dossiers
    for d in ["outputs", "logs", "checkpoints", "data"]:
        pathlib.Path(d).mkdir(exist_ok=True)
        logger.info(f"Directory checked/created: {d}")

    # Lecture du JSON
    try:
        with open(EVENTS_FILE, "r", encoding="utf-8-sig") as f:
            events_raw = json.load(f)
        logger.info(f"Successfully loaded {len(events_raw)} events from {EVENTS_FILE}")
    except Exception as e:
        logger.error(f"Failed to load JSON: {e}")
        return

    # Initialisation
    logger.info("Initializing queue and processor...")
    q = queue.Queue(maxsize=QUEUE_MAXSIZE)
    processor = StreamProcessor(WINDOW_SIZE, ALLOWED_LATENESS, WATERMARK_MARGIN)
    metrics = Metrics()

    # Chargement checkpoint
    logger.info("Checking for existing checkpoint...")
    load_checkpoint(processor, CHECKPOINT_PATH)

    # Demarrage source
    logger.info("Starting event source...")
    source = EventSource(events_raw, q, delay=0.3)
    source_thread = source.start()
    logger.info("Event source thread started")

    last_checkpoint = time.time()
    start_time = time.time()
    
    logger.info("Starting main processing loop...")
    event_count = 0

    while True:
        try:
            raw = q.get(timeout=2.0)
        except queue.Empty:
            if not source_thread.is_alive():
                logger.info("Queue empty and source thread finished, breaking loop")
                break
            continue

        if raw is None:
            logger.info("Sentinel received, stream ended")
            break

        event = Event.from_dict(raw)
        event_count += 1
        status = processor.process_event(event)
        metrics.record_latency(event.event_time)
        processor.flush_closed_windows()

        if time.time() - last_checkpoint >= CHECKPOINT_INTERVAL:
            save_checkpoint(processor, CHECKPOINT_PATH)
            last_checkpoint = time.time()

        # Afficher les metriques toutes les 5 secondes
        if event_count % 5 == 0:
            metrics.report(processor, q.qsize())

    # Flush final
    logger.info("Performing final flush...")
    for key in list(processor.state.keys()):
        sid, wk = key
        ws = processor.state[key]
        record = {
            "sensor_id": sid,
            "window_start": wk,
            "window_end": wk + WINDOW_SIZE,
            **ws.to_dict()
        }
        processor.flushed_windows.append(record)
    processor.state.clear()

    duration = time.time() - start_time

    # Exports
    logger.info("Exporting results...")
    export_aggregates_csv(processor.flushed_windows, "outputs/aggregates.csv")
    export_json(processor.late_events, "outputs/late_events.json")
    export_json(processor.dropped_events, "outputs/dropped_events.json")
    generate_run_report(processor, duration, "outputs/run_report.json")
    save_checkpoint(processor, CHECKPOINT_PATH)

    # Resume final
   
    logger.info("PIPELINE COMPLETED SUCCESSFULLY")
    logger.info(f"Total events processed: {processor.events_processed}")
    logger.info(f"Windows flushed: {len(processor.flushed_windows)}")
    logger.info(f"Late events: {len(processor.late_events)}")
    logger.info(f"Dropped events: {len(processor.dropped_events)}")
    logger.info(f"Duration: {duration:.2f} seconds")
    logger.info(f"Throughput: {processor.events_processed / max(duration, 0.01):.2f} evt/s")
    

if __name__ == "__main__":
    main()
