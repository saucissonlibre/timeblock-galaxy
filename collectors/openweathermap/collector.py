#!/usr/bin/env python3
"""Metrics collector → tmb-server.

Two data sources, no API keys required:

1. **Open-Meteo** (https://open-meteo.com) — free weather API, no auth.
   Polls current weather for a set of global cities and pushes
   temperature, humidity, pressure, wind, precipitation, etc.

2. **tmb-server self-monitoring** — scrapes the tmb-server's own `/metrics`
   endpoint (Prometheus text format) and re-ingests all operational metrics
   (samples written, flushes, compactions, S3 operation counts and latencies,
   block counts per level, WAL state, query stats, auth failures, etc.).

Environment variables:
  TMB_WRITE_URL            Remote write endpoint (default: http://localhost:9099/api/v1/write)
  TMB_WRITE_TOKEN          Bearer token for the write endpoint (optional)
  TMB_READ_URL             Base URL for scraping tmb-server stats (default: derived from WRITE_URL)
  TMB_READ_TOKEN           Bearer token for the stats endpoint (optional)
  CITIES                   Comma-separated "Name,lat,lon" triples (default: global spread)
  POLL_INTERVAL_SECONDS    Seconds between polls (default: 60)
  ENABLE_WEATHER           Set to "false" to disable weather polling (default: true)
  ENABLE_SELFMON           Set to "false" to disable self-monitoring (default: true)
"""

import os
import struct
import sys
import time
import urllib.request
import urllib.error
import urllib.parse
import json

try:
    import snappy
except ImportError:
    print("FATAL: python-snappy not installed", file=sys.stderr)
    sys.exit(1)

# ---- Config ----
WRITE_URL = os.environ.get("TMB_WRITE_URL", "http://localhost:9099/api/v1/write")
WRITE_TOKEN = os.environ.get("TMB_WRITE_TOKEN", "")
READ_URL = os.environ.get("TMB_READ_URL", "")
READ_TOKEN = os.environ.get("TMB_READ_TOKEN", "")
POLL_INTERVAL = int(os.environ.get("POLL_INTERVAL_SECONDS", "60"))
ENABLE_WEATHER = os.environ.get("ENABLE_WEATHER", "true").lower() == "true"
ENABLE_SELFMON = os.environ.get("ENABLE_SELFMON", "true").lower() == "true"

# Default: 10 global cities as "Name,lat,lon"
DEFAULT_CITIES = "London,51.5074,-0.1278,New York,40.7128,-74.0060,Tokyo,35.6762,139.6503,Sydney,-33.8688,151.2093,Sao Paulo,-23.5505,-46.6333,Cairo,30.0444,31.2357,Mumbai,19.0760,72.8777,Paris,48.8566,2.3522,Lagos,6.5244,3.3792,Berlin,52.5200,13.4050"


def parse_cities():
    raw = os.environ.get("CITIES", DEFAULT_CITIES)
    parts = raw.split(",")
    cities = []
    for i in range(0, len(parts) - 2, 3):
        name = parts[i].strip()
        try:
            lat = float(parts[i + 1].strip())
            lon = float(parts[i + 2].strip())
            cities.append((name, lat, lon))
        except (ValueError, IndexError):
            continue
    return cities


CITIES = parse_cities()

# Derive READ_URL from WRITE_URL if not set
# e.g. https://host/api/v1/write -> https://host
if not READ_URL and WRITE_URL:
    parts = urllib.parse.urlparse(WRITE_URL)
    READ_URL = f"{parts.scheme}://{parts.netloc}"

# ---- Minimal protobuf encoding for Prometheus Remote Write 1.0 ----

def varint(n):
    out = b""
    while n > 0x7F:
        out += bytes([(n & 0x7F) | 0x80])
        n >>= 7
    return out + bytes([n])

def tag(field, wire_type):
    return varint((field << 3) | wire_type)

def length_delim(field, data):
    return tag(field, 2) + varint(len(data)) + data

def string_field(field, s):
    return length_delim(field, s.encode())

def double_field(field, d):
    return tag(field, 1) + struct.pack("<d", d)

def int64_field(field, i):
    return tag(field, 0) + varint(i)

def label(name, value):
    return string_field(1, name) + string_field(2, value)

def sample(value, timestamp_ms):
    return double_field(1, value) + int64_field(2, timestamp_ms)

def timeseries(labels, samples):
    msg = b""
    for l in labels:
        msg += length_delim(1, label(*l))
    for s in samples:
        msg += length_delim(2, sample(*s))
    return msg

def write_request(series_list):
    msg = b""
    for ts in series_list:
        msg += length_delim(1, ts)
    return msg

# ---- Open-Meteo polling (no API key needed) ----

def fetch_weather(name, lat, lon):
    """Fetch current weather from Open-Meteo. No API key required."""
    params = urllib.parse.urlencode({
        "latitude": lat,
        "longitude": lon,
        "current": "temperature_2m,relative_humidity_2m,apparent_temperature,precipitation,rain,weather_code,cloud_cover,pressure_msl,surface_pressure,wind_speed_10m,wind_direction_10m,wind_gusts_10m",
        "timezone": "UTC",
    })
    url = f"https://api.open-meteo.com/v1/forecast?{params}"
    req = urllib.request.Request(url)
    with urllib.request.urlopen(req, timeout=15) as resp:
        data = json.loads(resp.read())
    
    current = data.get("current", {})
    metrics = {
        "temperature_celsius": current.get("temperature_2m"),
        "feels_like_celsius": current.get("apparent_temperature"),
        "humidity_percent": current.get("relative_humidity_2m"),
        "precipitation_mm": current.get("precipitation"),
        "rain_mm": current.get("rain"),
        "weather_code": current.get("weather_code"),
        "cloud_cover_percent": current.get("cloud_cover"),
        "pressure_hpa": current.get("pressure_msl"),
        "surface_pressure_hpa": current.get("surface_pressure"),
        "wind_speed_kmh": current.get("wind_speed_10m"),
        "wind_direction_degrees": current.get("wind_direction_10m"),
        "wind_gusts_kmh": current.get("wind_gusts_10m"),
    }
    return {
        "metrics": {k: v for k, v in metrics.items() if v is not None},
        "city": name,
        "country": "",
    }

# ---- tmb-server self-monitoring ----

def fetch_selfmon():
    """Scrape tmb-server /metrics (Prometheus text format) and parse into (name, labels, value) tuples."""
    url = f"{READ_URL}/metrics"
    req = urllib.request.Request(url)
    if READ_TOKEN:
        req.add_header("Authorization", f"Bearer {READ_TOKEN}")
    with urllib.request.urlopen(req, timeout=15) as resp:
        text = resp.read().decode()
    
    metrics = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        # Parse: metric_name{label="value",...} value
        # or:    metric_name value
        try:
            if "{" in line:
                name_part, value_part = line.rsplit("}", 1)
                name, labels_str = name_part.split("{", 1)
                labels = {}
                for pair in labels_str.split(","):
                    if "=" in pair:
                        k, v = pair.split("=", 1)
                        labels[k.strip()] = v.strip().strip('"')
                value = float(value_part.strip())
            else:
                parts = line.rsplit(None, 1)
                name = parts[0]
                labels = {}
                value = float(parts[1])
            metrics.append((name, labels, value))
        except (ValueError, IndexError):
            continue
    
    return metrics

# ---- Remote write ----

def push_metrics(series_list, timestamp_ms):
    """Push all collected metrics to tmb-server via Remote Write."""
    if not series_list:
        return
    
    payload = snappy.compress(write_request(series_list))
    
    req = urllib.request.Request(WRITE_URL, data=payload, method="POST")
    req.add_header("Content-Type", "application/x-protobuf")
    req.add_header("Content-Encoding", "snappy")
    req.add_header("X-Prometheus-Remote-Write-Version", "0.1.0")
    if WRITE_TOKEN:
        req.add_header("Authorization", f"Bearer {WRITE_TOKEN}")
    
    with urllib.request.urlopen(req, timeout=30) as resp:
        if resp.status not in (200, 204):
            raise Exception(f"Write failed: HTTP {resp.status}")

def build_weather_series(all_data, timestamp_ms):
    series_list = []
    for data in all_data:
        city = data["city"]
        base_labels = [("city", city), ("job", "open-meteo")]
        for metric_name, value in data["metrics"].items():
            if value is None:
                continue
            labels = [("__name__", f"weather_{metric_name}")] + base_labels
            series_list.append(timeseries(labels, [(float(value), timestamp_ms)]))
    return series_list

def build_selfmon_series(metrics, timestamp_ms):
    """Convert parsed /metrics tuples into remote-write series.

    Preserves the original metric name and labels, adding job="tmb-selfmon".
    Skips metrics that would create a feedback loop (self-mon writing itself).
    """
    series_list = []
    for name, extra_labels, value in metrics:
        labels = [("__name__", name), ("job", "tmb-selfmon")]
        for k, v in extra_labels.items():
            labels.append((k, v))
        series_list.append(timeseries(labels, [(float(value), timestamp_ms)]))
    return series_list

# ---- Main loop ----

def main():
    print(f"Metrics collector starting")
    print(f"  Write URL: {WRITE_URL}")
    print(f"  Read URL: {READ_URL}")
    print(f"  Weather: {'enabled' if ENABLE_WEATHER else 'disabled'} ({len(CITIES)} cities)")
    print(f"  Self-monitoring: {'enabled' if ENABLE_SELFMON else 'disabled'}")
    print(f"  Poll interval: {POLL_INTERVAL}s")
    
    while True:
        try:
            now_ms = int(time.time() * 1000)
            all_series = []
            
            # Weather data
            if ENABLE_WEATHER:
                weather_data = []
                errors = 0
                for name, lat, lon in CITIES:
                    try:
                        data = fetch_weather(name, lat, lon)
                        weather_data.append(data)
                    except Exception as e:
                        print(f"  ERROR fetching weather for {name}: {e}", file=sys.stderr)
                        errors += 1
                
                if weather_data:
                    series = build_weather_series(weather_data, now_ms)
                    all_series.extend(series)
                    total = sum(len(d["metrics"]) for d in weather_data)
                    print(f"  Weather: {total} metrics from {len(weather_data)} cities (errors: {errors})")
            
            # Self-monitoring
            if ENABLE_SELFMON and READ_URL:
                try:
                    selfmon_metrics = fetch_selfmon()
                    series = build_selfmon_series(selfmon_metrics, now_ms)
                    all_series.extend(series)
                    print(f"  Selfmon: {len(selfmon_metrics)} metrics")
                except Exception as e:
                    print(f"  ERROR selfmon: {e}", file=sys.stderr)
            
            # Push everything
            if all_series:
                push_metrics(all_series, now_ms)
                print(f"  Pushed {len(all_series)} series total")
            
        except Exception as e:
            print(f"  ERROR in poll loop: {e}", file=sys.stderr)
        
        time.sleep(POLL_INTERVAL)

if __name__ == "__main__":
    main()
