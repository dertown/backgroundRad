#!/usr/bin/env python3
"""
Geiger counter (J305 tube) -> Raspberry Pi GPIO -> Splunk HEC.

Configuration is read from environment variables (see CONFIG below), so no
secrets live in the source file.  Minimum required:

    export SPLUNK_HEC_TOKEN="your-hec-token"
    python3 radiation_monitor.py
"""

import json
import logging
import os
import signal
import socket
import sys
import threading
import time
from collections import deque

import requests
import urllib3
import RPi.GPIO as GPIO


# ----------------------------------------------------------------------
# CONFIG (environment variables, with sane defaults)
# ----------------------------------------------------------------------
def _env_float(name, default):
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return float(default)


def _env_int(name, default):
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return int(default)


def _env_verify(name, default="false"):
    """True/False, or a path to a CA bundle for self-signed certs."""
    val = os.environ.get(name, default).strip()
    if val.lower() in ("1", "true", "yes", "on"):
        return True
    if val.lower() in ("0", "false", "no", "off", ""):
        return False
    return val  # treated as CA bundle path


SPLUNK_HEC_URL = os.environ.get(
    "SPLUNK_HEC_URL", "https://192.168.1.13:8088/services/collector")
SPLUNK_HEC_TOKEN = os.environ.get("SPLUNK_HEC_TOKEN", "")
VERIFY_TLS = _env_verify("VERIFY_TLS", "false")   # or a CA bundle path

HOSTNAME = os.environ.get("EVENT_HOST", socket.gethostname())
SOURCE = os.environ.get("EVENT_SOURCE", "radiation_monitor")
SOURCETYPE = os.environ.get("EVENT_SOURCETYPE", "_json")
# Optional: send to a specific index (leave empty to use the token default)
SPLUNK_INDEX = os.environ.get("SPLUNK_INDEX", "")

GPIO_PIN = _env_int("GPIO_PIN", 7)                 # BOARD numbering
# The J305 has a dead time of ~90 us, so keep debounce short.  The original
# 200 ms value capped the counter at 5 clicks/s (300 CPM) and silently
# under-counted anything above that.
BOUNCETIME_MS = _env_int("BOUNCETIME_MS", 2)

WINDOW_SECONDS = _env_float("WINDOW_SECONDS", 60)  # sliding CPM window
REPORT_INTERVAL = _env_float("REPORT_INTERVAL", 10)  # seconds between reports
HTTP_TIMEOUT = _env_float("HTTP_TIMEOUT", 5)
MAX_BUFFER = _env_int("MAX_BUFFER", 2000)          # events kept while offline
BATCH_SIZE = _env_int("BATCH_SIZE", 100)           # events per HEC request

# J305 conversion factor: 1 CPM = 1/151 uSv/h
USVH_FACTOR = 1.0 / 151.0

log = logging.getLogger("radiation_monitor")


# ----------------------------------------------------------------------
# Pulse counting
# ----------------------------------------------------------------------
class PulseCounter:
    """Thread-safe sliding-window pulse counter (monotonic clock)."""

    def __init__(self, window):
        self.window = window
        self._pulses = deque()
        self._lock = threading.Lock()
        self.total = 0
        self.started = time.monotonic()

    def pulse(self, _channel=None):
        """GPIO interrupt callback."""
        now = time.monotonic()
        with self._lock:
            self._pulses.append(now)
            self.total += 1

    def snapshot(self):
        """Return (count_in_window, effective_window_seconds, total)."""
        now = time.monotonic()
        cutoff = now - self.window
        with self._lock:
            while self._pulses and self._pulses[0] < cutoff:
                self._pulses.popleft()
            count = len(self._pulses)
            total = self.total
        # During warm-up the window is not yet full; use elapsed time so the
        # first minute isn't under-reported.
        effective = min(self.window, max(now - self.started, 1e-6))
        return count, effective, total


# ----------------------------------------------------------------------
# Splunk HEC client with offline buffering
# ----------------------------------------------------------------------
class SplunkSender:
    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Splunk {SPLUNK_HEC_TOKEN}",
            "Content-Type": "application/json",
        })
        self.buffer = deque(maxlen=MAX_BUFFER)
        self.dropped = 0
        self._last_error = None
        if VERIFY_TLS is False:
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    def _wrap(self, event, ts):
        payload = {
            "time": round(ts, 3),
            "host": HOSTNAME,
            "source": SOURCE,
            "sourcetype": SOURCETYPE,
            "event": event,
        }
        if SPLUNK_INDEX:
            payload["index"] = SPLUNK_INDEX
        return payload

    def enqueue(self, event, ts=None):
        if len(self.buffer) == self.buffer.maxlen:
            self.dropped += 1  # oldest event is about to be discarded
        self.buffer.append(self._wrap(event, ts or time.time()))

    def flush(self):
        """Send buffered events in batches. Stops at the first failure."""
        while self.buffer:
            batch = [self.buffer[i]
                     for i in range(min(BATCH_SIZE, len(self.buffer)))]
            # HEC accepts multiple JSON objects concatenated in one body.
            body = "".join(json.dumps(e) for e in batch)
            try:
                resp = self.session.post(
                    SPLUNK_HEC_URL, data=body,
                    verify=VERIFY_TLS, timeout=HTTP_TIMEOUT)
                resp.raise_for_status()
            except requests.RequestException as exc:
                self._log_failure(exc)
                return False
            for _ in batch:
                self.buffer.popleft()
            if self._last_error is not None:
                log.info("Splunk HEC reachable again (%d events pending)",
                         len(self.buffer))
                self._last_error = None
        return True

    def _log_failure(self, exc):
        # Log on the first failure and whenever the error text changes,
        # not every cycle, to avoid flooding the journal while offline.
        msg = str(exc)
        if msg != self._last_error:
            log.warning("Splunk send failed (%d buffered, %d dropped): %s",
                        len(self.buffer), self.dropped, msg)
            self._last_error = msg

    def close(self):
        self.session.close()


# ----------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------
def build_event(counter):
    count, window, total = counter.snapshot()
    cpm = count * 60.0 / window
    usvh = cpm * USVH_FACTOR
    # Poisson counting uncertainty (1 sigma), expressed in CPM
    cpm_sigma = (count ** 0.5) * 60.0 / window
    return {
        "cpm": round(cpm, 2),
        "usvh": round(usvh, 5),
        "cpm_sigma": round(cpm_sigma, 2),
        "window_s": round(window, 1),
        "total_counts": total,
    }


def main():
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(message)s")

    if not SPLUNK_HEC_TOKEN:
        log.error("SPLUNK_HEC_TOKEN is not set; refusing to start.")
        return 2

    stop = threading.Event()

    def _handle_signal(signum, _frame):
        log.info("Received signal %s, shutting down", signum)
        stop.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    counter = PulseCounter(WINDOW_SECONDS)
    sender = SplunkSender()
    gpio_ready = False

    try:
        GPIO.setmode(GPIO.BOARD)
        GPIO.setup(GPIO_PIN, GPIO.IN, pull_up_down=GPIO.PUD_UP)
        GPIO.add_event_detect(GPIO_PIN, GPIO.FALLING,
                              callback=counter.pulse,
                              bouncetime=BOUNCETIME_MS)
        gpio_ready = True
        log.info("Listening on BOARD pin %d (bouncetime %d ms)",
                 GPIO_PIN, BOUNCETIME_MS)

        # Startup event doubles as a connectivity test; failure is not fatal,
        # it is buffered and retried.
        sender.enqueue({"message": "radiation monitor started"})
        sender.flush()

        # Drift-free schedule: next report is based on the previous target,
        # not on how long the last iteration happened to take.
        next_report = time.monotonic() + REPORT_INTERVAL
        while not stop.wait(max(0.0, next_report - time.monotonic())):
            next_report += REPORT_INTERVAL
            event = build_event(counter)
            log.info("CPM=%.1f  uSv/h=%.4f  (window %.0fs)",
                     event["cpm"], event["usvh"], event["window_s"])
            sender.enqueue(event)
            sender.flush()

        # Best-effort final flush on shutdown
        sender.flush()
    finally:
        if gpio_ready:
            try:
                GPIO.remove_event_detect(GPIO_PIN)
            except Exception:
                pass
            GPIO.cleanup()
        sender.close()
        log.info("Stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
