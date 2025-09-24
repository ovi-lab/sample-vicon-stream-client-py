import json
import threading
import time
import os
from datetime import datetime
from copy import deepcopy
import websocket  # pip install websocket-client
import logging

logging.basicConfig(level=logging.INFO)


class SubjectDataManagerPy:
    def __init__(self, base_uri,
                 subjects=None,
                 enable_write=False,
                 path_to_data_dir=".",
                 file_name_base="Session",
                 write_interval_seconds=5,
                 reconnect_delay_seconds=1):
        self.base_uri = base_uri
        self.subject_list = list(subjects) if subjects else []
        self.data = {}        # deserialized data per subject
        self.raw_data = {}    # raw JSON string per subject
        self.enable_write = enable_write
        self.path_to_data_dir = path_to_data_dir
        self.file_name_base = file_name_base
        self.write_interval_seconds = write_interval_seconds
        self.reconnect_delay_seconds = reconnect_delay_seconds

        # buffer of frames to write: mapping timestamp_ms -> snapshot of `data`
        self.data_to_write = {}
        self.lock = threading.Lock()

        self._ws_app = None
        self._ws_thread = None
        self._running = False
        self._writer_thread = None
        # compute filepath (unique by timestamp)
        ts = datetime.now().strftime("%d-%m-%y_%H-%M-%S")
        filename = f"{self.file_name_base}_{ts}.jsonl.txt"  # jsonl stored as .txt (like your C#)
        self.path_to_recorded_file = os.path.join(self.path_to_data_dir, filename)
        os.makedirs(self.path_to_data_dir, exist_ok=True)

    def register_subject(self, name):
        if name not in self.subject_list:
            self.subject_list.append(name)

    def unregister_subject(self, name):
        if name in self.subject_list:
            self.subject_list.remove(name)

    def connect(self):
        if self._running:
            return
        self._running = True
        self._ws_app = websocket.WebSocketApp(
            self.base_uri,
            on_open=self._on_open,
            on_message=self._on_message,
            on_error=self._on_error,
            on_close=self._on_close,
        )
        self._ws_thread = threading.Thread(target=self._run_ws_forever, daemon=True)
        self._ws_thread.start()

        if self.enable_write:
            self._writer_thread = threading.Thread(target=self._periodic_writer, daemon=True)
            self._writer_thread.start()

    def disconnect(self):
        self._running = False
        try:
            if self._ws_app:
                self._ws_app.close()
        except Exception:
            pass

    def _run_ws_forever(self):
        while self._running:
            try:
                logging.info("Connecting to websocket: %s", self.base_uri)
                # run_forever will block; when it returns (close/error), loop can retry
                self._ws_app.run_forever()
            except Exception as ex:
                logging.exception("Websocket run_forever crashed: %s", ex)
            if self._running and self.subject_list:
                logging.info("Reconnecting in %s seconds...", self.reconnect_delay_seconds)
                time.sleep(self.reconnect_delay_seconds)
            else:
                break

    # websocket callbacks
    def _on_open(self, ws):
        logging.info("Websocket opened")

    def _on_error(self, ws, error):
        logging.warning("Websocket error: %s", error)

    def _on_close(self, ws, close_status_code, close_msg):
        logging.info("Websocket closed: %s %s", close_status_code, close_msg)

    def _on_message(self, ws, message):
        # message is usually a text JSON string
        try:
            payload = json.loads(message)
        except Exception:
            logging.exception("Failed to parse JSON message")
            return

        ts_ms = int(time.time() * 1000)

        # For each registered subject, pick data if present, else None (mirrors C# behaviour)
        for subject in self.subject_list:
            if subject in payload:
                subj_obj = payload[subject]
                self.data[subject] = subj_obj
                # keep raw string for subject
                try:
                    self.raw_data[subject] = json.dumps(subj_obj)
                except Exception:
                    self.raw_data[subject] = str(subj_obj)
            else:
                self.data[subject] = None
                self.raw_data[subject] = None
                logging.debug("Missing subject data in frame for `%s`", subject)

        if self.enable_write:
            with self.lock:
                # store a deep copy snapshot of current data so later writes are consistent
                self.data_to_write[str(ts_ms)] = deepcopy(self.data)

    # periodic writer: flushes buffered frames to jsonl file every write_interval_seconds
    def _periodic_writer(self):
        while self._running:
            time.sleep(self.write_interval_seconds)
            self._flush_to_file()

        # before exit flush remaining
        self._flush_to_file()

    def _flush_to_file(self):
        with self.lock:
            if not self.data_to_write:
                return
            # write all buffered frames as one JSON per line (jsonl)
            try:
                with open(self.path_to_recorded_file, "a", encoding="utf-8") as f:
                    # each line is a JSON object that maps timestamp -> subject-data map
                    for ts, snapshot in self.data_to_write.items():
                        line = json.dumps({ts: snapshot}, separators=(",", ":"))
                        f.write(line + "\n")
                    logging.info("Appended %d frames to %s", len(self.data_to_write), self.path_to_recorded_file)
                self.data_to_write.clear()
            except Exception:
                logging.exception("Failed to flush data to file")

    # helper to get current data
    def get_data(self):
        return deepcopy(self.data)

    def get_raw_data(self):
        return deepcopy(self.raw_data)


if __name__ == "__main__":
    # Example usage
    URL = "ws://viconmx.hcilab.ok.ubc.ca:5001/marker/"  # change as needed
    subjects = ["test"]  # replace with actual subject names

    mgr = SubjectDataManagerPy(
        base_uri=URL,
        subjects=subjects,
        enable_write=True,
        path_to_data_dir="./recorded",
        file_name_base="Session",
        write_interval_seconds=5,
    )
    mgr.connect()

    try:
        # run for 60 seconds as an example
        run_seconds = 60
        t0 = time.time()
        while time.time() - t0 < run_seconds:
            # inspect latest data
            d = mgr.get_data()
            if d:
                logging.info("Latest: %s", d)
            time.sleep(1.0)
    except KeyboardInterrupt:
        pass
    finally:
        mgr.disconnect()
        # give some time to flush writes
        time.sleep(1.0)
