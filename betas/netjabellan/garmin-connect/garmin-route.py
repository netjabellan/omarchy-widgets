"""Fetch Garmin summaries and decode the latest FIT activity for the OWL widget."""
import argparse
from bisect import bisect_left
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from email.utils import parsedate_to_datetime
import getpass
from http.server import BaseHTTPRequestHandler, HTTPServer
import io
import json
import math
import os
from pathlib import Path
import re
import secrets
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener, urlopen
from zipfile import BadZipFile, ZipFile, is_zipfile

from garmin_fit_sdk import Decoder, Stream


BASE = "https://personal.connectapi.garmin.com"
TOKEN_PATH = "/personalapitoken-service/personal-api/personal-api-key/token"
DATA = Path.home() / ".config" / "garmin-route"
KEY_FILE = DATA / "key"
GOOGLE_KEY_FILE = DATA / "google-key"
CACHE_FILE = DATA / "route.json"
VIEWER_PORT = 8769
MAX_BYTES = 32 * 1024 * 1024
MAX_POINTS = 240
REPLAY_STEPS = 160
TILE_SIZE = 256
MAP_WIDTH = 960
MAP_HEIGHT = 256
TILE_CACHE = DATA / "osm"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def request(path, authorization, method="GET", timeout=12, accept=None):
    headers = {"Authorization": authorization}
    if accept:
        headers["Accept"] = accept
    req = Request(BASE + path, headers=headers, method=method)
    with build_opener(NoRedirect()).open(req, timeout=timeout) as result:
        body = result.read(MAX_BYTES + 1)
    if len(body) > MAX_BYTES:
        raise ValueError("response too large")
    return body


def token_for(key, timeout=12):
    token = request(TOKEN_PATH, "ApiKey " + key, "POST", timeout=timeout).decode().strip()
    if len(token.split(".")) != 3:
        raise ValueError("invalid token response")
    return token


def calendar_month(month):
    from calendar import monthrange

    first = date.fromisoformat(month + "-01")
    end = first.replace(day=monthrange(first.year, first.month)[1])
    token = token_for(KEY_FILE.read_text().strip())
    items = []
    fields = ("activityId", "startTimeLocal", "activityName", "activityType", "distance", "duration")
    while len(items) < 1000:
        query = urlencode({"start": len(items), "limit": 99, "startDate": first, "endDate": end})
        page = json.loads(request("/activitylist-service/activities/search/activities?" + query,
                                  "Bearer " + token, accept="application/json"))
        if not isinstance(page, list):
            raise ValueError("invalid activities")
        items.extend({k: a.get(k) for k in fields} for a in page)
        if len(page) < 99:
            break
    return {"month": month, "ok": True, "out": items[:1000], "partial": len(items) > 1000}


def summary(first_day, today, prior_monday):
    try:
        key = KEY_FILE.read_text().strip()
    except FileNotFoundError:
        return {"status": "setup"}
    except OSError:
        return {"status": "retry"}
    try:
        token = token_for(key)
    except HTTPError as error:
        return {"status": "key" if error.code in (400, 401, 403, 404) else "retry"}
    except (OSError, ValueError):
        return {"status": "retry"}

    first_day, today, prior_monday = [date.fromisoformat(day).isoformat()
                                      for day in (first_day, today, prior_monday)]
    daily = urlencode({"startDate": first_day, "endDate": today})
    daily_today = urlencode({"startDate": today, "endDate": today})
    weekly = urlencode({"start": 0, "limit": 99, "startDate": prior_monday, "endDate": today})
    activities = "/activitylist-service/activities/search/activities"
    endpoints = {
        "recent": f"{activities}?start=0&limit=10",
        "wellness": f"/usersummary-service/v2/dailysummaries?{daily}",
        "sleep": f"/sleep-service/sleep/dailySleepSummariesByDate?{daily}",
        "hrv": f"/hrv-service/hrv/daily/{first_day}/{today}",
        "battery": f"/wellness-service/wellness/bodyBattery/reports/daily?{daily_today}",
        "training": f"{activities}?{weekly}",
    }

    def get(path):
        try:
            payload = request(path, "Bearer " + token, accept="application/json")
            return {"ok": True, "code": 200, "out": json.loads(payload)}
        except HTTPError as error:
            return {"ok": False, "code": error.code}
        except (OSError, ValueError):
            return {"ok": False, "code": -1}

    with ThreadPoolExecutor(max_workers=len(endpoints)) as pool:
        results = dict(zip(endpoints, pool.map(get, endpoints.values())))
    if any(reply["ok"] for reply in results.values()):
        return {"status": "ready", "received": int(time.time()), **results}
    return {"status": "key" if all(reply["code"] in (401, 403) for reply in results.values()) else "retry"}


def activity_fit(activity, token, timeout=12):
    return request("/download-service/files/activity/" + activity, "Bearer " + token, timeout=timeout)


def private_write(path, content):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as pending:
        pending.write(content.encode() if isinstance(content, str) else content)
    os.replace(pending.name, path)


def fit_messages(payload):
    archive = io.BytesIO(payload)
    if is_zipfile(archive):
        with ZipFile(archive) as zipped:
            fits = [entry for entry in zipped.infolist()
                    if entry.filename.lower().endswith(".fit") and entry.file_size <= MAX_BYTES]
            if not fits:
                raise ValueError("no FIT activity in archive")
            payload = zipped.read(max(fits, key=lambda entry: entry.file_size))
    decoder = Decoder(Stream.from_byte_array(bytearray(payload)))
    if not decoder.is_fit():
        raise ValueError("invalid FIT activity")
    messages, errors = decoder.read()
    if errors and not messages.get("record_mesgs"):
        raise ValueError("could not decode FIT activity")
    return messages


def fit_records(payload):
    return fit_messages(payload).get("record_mesgs", [])


def device_name(messages):
    creator = next((d for d in messages.get("device_info_mesgs", [])
                    if d.get("device_index") in ("creator", 0)), {})
    info = next(iter(messages.get("file_id_mesgs", [])), {})
    for row in (creator, info):
        if row.get("product_name"):
            return row["product_name"]
        model = row.get("garmin_product")
        if isinstance(model, str):
            name = re.sub(r"(?<=[a-z])(?=\d)", " ", model.replace("_", " ")).title()
            return "Garmin " + name.replace("Mm", " mm").replace("Amoled", "AMOLED")
    return "Dispositivo"


def watch_battery(messages):
    levels = {}
    for row in messages.get("battery_mesgs", []):
        level, stamp = row.get("capacity"), row.get("timestamp")
        if isinstance(level, (int, float)) and 0 <= level <= 100 and hasattr(stamp, "timestamp"):
            levels[stamp.timestamp()] = level
    if len(levels) < 2:
        return None
    stamps = sorted(levels)
    first, last = stamps[0], stamps[-1]
    times = [r["timestamp"].timestamp() for r in messages.get("record_mesgs", [])
             if hasattr(r.get("timestamp"), "timestamp")]
    begin, finish = (min(times), max(times)) if times else (first, last)
    if finish <= begin:
        begin, finish = first, last
    count = min(960, len(stamps))
    selected = [stamps[round(i * (len(stamps)-1)/(count-1))] for i in range(count)]
    return {"start": levels[first], "end": levels[last], "seconds": last-first,
            "points": [[(t-begin)/(finish-begin), levels[t]] for t in selected]}



def gps_records(records):
    for record in records:
        lat = record.get("position_lat")
        lon = record.get("position_long")
        if not isinstance(lat, int) or not isinstance(lon, int):
            continue
        if not (-2**30 <= lat <= 2**30 and -2**31 <= lon < 2**31 - 1):
            continue
        yield lat, lon, record


def coordinates(records):
    points = []
    for lat, lon, _ in gps_records(records):
        if not points or points[-1] != (lat, lon):
            points.append((lat, lon))
    return points


def activity_replay(records):
    """Sample telemetry and interpolate GPS on the same elapsed-time grid."""
    timed = [record for record in records if record.get("timestamp") is not None]
    timed.sort(key=lambda record: record["timestamp"])
    if len(timed) < 2:
        return None, []
    start = timed[0]["timestamp"]
    elapsed = [(record["timestamp"] - start).total_seconds() for record in timed]
    duration = elapsed[-1]
    if duration <= 0:
        return None, []

    slots = [duration * i / REPLAY_STEPS for i in range(REPLAY_STEPS + 1)]
    samples = [[None, None] for _ in slots]
    errors = [[math.inf, math.inf] for _ in slots]
    for seconds, record in zip(elapsed, timed):
        index = round(seconds * REPLAY_STEPS / duration)
        altitude = record.get("enhanced_altitude")
        if altitude is None:
            altitude = record.get("altitude")
        for field, value in enumerate((altitude, record.get("heart_rate"))):
            if not isinstance(value, (int, float)) or not math.isfinite(value):
                continue
            if field == 1 and not 0 < value <= 255:
                continue
            error = abs(seconds - slots[index])
            if error < errors[index][field]:
                samples[index][field] = round(value, 1)
                errors[index][field] = error

    gps = list(gps_records(timed))
    if not gps:
        return {"duration": duration, "samples": samples}, []
    gps_times = [(record["timestamp"] - start).total_seconds() for _, _, record in gps]
    positions = []
    for seconds in slots:
        right = bisect_left(gps_times, seconds)
        if right == 0:
            positions.append(gps[0][:2])
        elif right == len(gps):
            positions.append(gps[-1][:2])
        else:
            lat0, lon0, _ = gps[right - 1]
            lat1, lon1, _ = gps[right]
            fraction = (seconds - gps_times[right - 1]) / (gps_times[right] - gps_times[right - 1])
            delta_lon = (lon1 - lon0 + 2**31) % 2**32 - 2**31
            positions.append((lat0 + (lat1 - lat0) * fraction, lon0 + delta_lon * fraction))
    return {"duration": duration, "samples": samples}, positions


def simplify(points):
    """Keep the largest turns first, retaining the two endpoints."""
    import heapq

    def segment(start, end):
        ax, ay = points[start]
        bx, by = points[end]
        dx, dy = bx - ax, by - ay
        size = dx * dx + dy * dy
        farthest, error = None, 0
        for i in range(start + 1, end):
            x, y = points[i]
            offset = min(1, max(0, ((x - ax) * dx + (y - ay) * dy) / size)) if size else 0
            distance = (x - ax - offset * dx)**2 + (y - ay - offset * dy)**2
            if distance > error:
                farthest, error = i, distance
        if farthest is not None:
            heapq.heappush(pending, (-error, start, end, farthest))

    pending = []
    end = len(points) - 1
    keep = {0, end}
    segment(0, end)
    while pending and len(keep) < MAX_POINTS:
        error, start, end, pivot = heapq.heappop(pending)
        if -error < 0.000002:
            break
        keep.add(pivot)
        segment(start, pivot)
        segment(pivot, end)
    return [points[index] for index in sorted(keep)]


def project(points, positions):
    if len(points) < 2:
        return None
    lat0, lon0 = points[0]
    longitude_scale = math.cos(lat0 * math.pi / 2**31)
    # Unwrap longitude around the start so crossings of the date line stay continuous.
    def xy_for(lat, lon):
        return ((lon - lon0 + 2**31) % 2**32 - 2**31) * longitude_scale, lat0 - lat

    xy = [xy_for(lat, lon) for lat, lon in points]
    xs, ys = zip(*xy)
    left, right, top, bottom = min(xs), max(xs), min(ys), max(ys)
    width, height = right - left, bottom - top
    scale = max(width, height)
    if scale <= 0:
        return None
    def center(x, y):
        return (round((x - (left + right) / 2) / scale, 5),
                round((y - (top + bottom) / 2) / scale, 5))

    return {"width": width / scale, "height": height / scale,
            "points": simplify([center(x, y) for x, y in xy]),
            "replay": [center(*xy_for(lat, lon)) for lat, lon in positions]}


def tile(job):
    zoom, x, y = job
    wrapped_x = x % 2**zoom
    png = TILE_CACHE / f"{zoom}-{wrapped_x}-{y}.png"
    info_path = png.with_suffix(".json")
    try:
        previous = json.loads(info_path.read_text())
    except (OSError, ValueError):
        previous = {}
    if png.is_file() and previous.get("expires", 0) > time.time():
        return str(png)

    headers = {"User-Agent": "Omalauncher-Garmin-Route/1.1"}
    for saved, header in (("etag", "If-None-Match"), ("modified", "If-Modified-Since")):
        if png.is_file() and previous.get(saved):
            headers[header] = previous[saved]
    request = Request(f"https://tile.openstreetmap.org/{zoom}/{wrapped_x}/{y}.png", headers=headers)
    try:
        with urlopen(request, timeout=4) as response:
            data = response.read(512 * 1024 + 1)
            if not data.startswith(b"\x89PNG\r\n\x1a\n") or len(data) > 512 * 1024:
                return str(png) if png.is_file() else None
            private_write(png, data)
            response_headers = response.headers
    except HTTPError as error:
        if error.code != 304:
            return str(png) if png.is_file() else None
        response_headers = error.headers
    except (URLError, OSError):
        return str(png) if png.is_file() else None

    max_age = next((part.strip().partition("=")[2] for part in
                    response_headers.get("Cache-Control", "").split(",")
                    if part.strip().startswith("max-age=")), "")
    expires = time.time() + 7 * 86400
    if max_age.isdecimal():
        expires = time.time() + max(0, int(max_age) - int(response_headers.get("Age", "0") or "0"))
    elif response_headers.get("Expires"):
        try:
            expires = parsedate_to_datetime(response_headers["Expires"]).timestamp()
        except (ValueError, TypeError):
            pass
    private_write(info_path, json.dumps({"expires": expires,
                                         "etag": response_headers.get("ETag", previous.get("etag")),
                                         "modified": response_headers.get("Last-Modified", previous.get("modified"))}))
    return str(png)


def map_view(points, positions):
    lon0 = points[0][1]
    def mercator(lat, lon):
        degrees = max(-85.05112878, min(85.05112878, lat * 180 / 2**31))
        unwrapped = lon0 + (lon - lon0 + 2**31) % 2**32 - 2**31
        return ((unwrapped / 2**31 + 1) / 2,
                (1 - math.asinh(math.tan(math.radians(degrees))) / math.pi) / 2)

    xy = [mercator(lat, lon) for lat, lon in points]
    xs, ys = zip(*xy)
    left, right, top, bottom = min(xs), max(xs), min(ys), max(ys)
    extent = max((right - left) * TILE_SIZE / (MAP_WIDTH - 80),
                 (bottom - top) * TILE_SIZE / (MAP_HEIGHT - 64))
    zoom = max(0, min(18, math.floor(-math.log2(extent)))) if extent else 18
    world = TILE_SIZE * 2**zoom
    center_x, center_y = (left + right) * world / 2, (top + bottom) * world / 2
    jobs = []
    for y in range(math.floor((center_y - MAP_HEIGHT / 2) / TILE_SIZE),
                   math.ceil((center_y + MAP_HEIGHT / 2) / TILE_SIZE)):
        if 0 <= y < 2**zoom:
            for x in range(math.floor((center_x - MAP_WIDTH / 2) / TILE_SIZE),
                           math.ceil((center_x + MAP_WIDTH / 2) / TILE_SIZE)):
                jobs.append((zoom, x, y))
    with ThreadPoolExecutor(max_workers=4) as pool:
        images = list(pool.map(tile, jobs))
    if not any(images):
        return None
    tiles = [{"path": path, "x": x * TILE_SIZE - center_x, "y": y * TILE_SIZE - center_y}
             for (_, x, y), path in zip(jobs, images) if path]
    return {"width": MAP_WIDTH, "height": MAP_HEIGHT, "tiles": tiles,
            "points": [[round(x * MAP_WIDTH, 2), round(y * MAP_WIDTH, 2)]
                       for x, y in simplify([((px * world - center_x) / MAP_WIDTH,
                                              (py * world - center_y) / MAP_WIDTH) for px, py in xy])],
            "replay": [[round(px * world - center_x, 2), round(py * world - center_y, 2)]
                       for px, py in (mercator(lat, lon) for lat, lon in positions)]}


def add_map(result):
    points = result.pop("coordinates", None)
    positions = result.pop("replayCoordinates", [])
    if points:
        try:
            result["map"] = map_view(points, positions)
        except (OSError, ValueError):
            pass
    return result


def refresh_widget():
    try:
        subprocess.run(["/usr/local/bin/owl-send", "66-garmin-connect.owl", "refresh"],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=7)
    except (OSError, subprocess.TimeoutExpired):
        pass


def configure_google():
    try:
        key = getpass.getpass("Clave de Google Maps JavaScript API: ").strip()
    except EOFError:
        return
    if not key:
        return
    if not re.fullmatch(r"[A-Za-z0-9_-]{20,200}", key):
        print("El formato de la clave no es válido.")
        return
    private_write(GOOGLE_KEY_FILE, key)
    refresh_widget()
    print("Clave guardada. Abre Google Maps desde la baldosa para probarla.")


def viewer_page(points, key, activity, error, duration=None):
    template = Path(__file__).with_name("garmin-google-map.html").read_text()
    return (template.replace("__GARMIN_COORDINATES__", json.dumps(points, separators=(",", ":")))
            .replace("__GOOGLE_MAPS_KEY__", json.dumps(key))
            .replace("__GARMIN_ACTIVITY__", activity)
            .replace("__GARMIN_ERROR__", json.dumps(error))
            .replace("__GARMIN_DURATION__", json.dumps(duration))).encode()


def read_route_cache(activity):
    # Reuse the pre-history cache when it contains the requested activity.
    for path in (DATA / "routes" / f"{activity}.json", CACHE_FILE):
        try:
            cached = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        if cached.get("activity") == activity:
            return cached
    return {}


def viewer_route(activity):
    cached = read_route_cache(activity)
    same_activity = cached.get("activity") == activity
    if same_activity and cached.get("status") == "empty":
        return []
    try:
        token = token_for(KEY_FILE.read_text().strip(), timeout=7)
        records = fit_records(activity_fit(activity, token, timeout=7))
    except (URLError, OSError, ValueError, BadZipFile):
        if not same_activity or not cached.get("coordinates"):
            raise
        return [{"lat": lat * 180 / 2**31, "lng": lon * 180 / 2**31}
                for lat, lon in cached["coordinates"]]

    start = next((record["timestamp"] for record in records if record.get("timestamp") is not None), None)
    points = []
    for lat, lon, record in gps_records(records):
        stamp = record.get("timestamp")
        points.append({
            "lat": lat * 180 / 2**31,
            "lng": lon * 180 / 2**31,
            "seconds": max(0, (stamp - start).total_seconds()) if stamp is not None else None,
            "meters": record.get("distance"),
        })
    return points


def open_google(activity, duration=None):
    if not activity.isascii() or not activity.isdecimal():
        return
    try:
        key = GOOGLE_KEY_FILE.read_text().strip()
    except OSError:
        return
    try:
        points = viewer_route(activity)
        error = None if len(points) >= 2 else "Esta actividad no tiene puntos GPS."
    except (URLError, OSError, ValueError, BadZipFile):
        points = []
        error = "No se pudo descargar el recorrido de esta actividad."
    duration = duration if duration and math.isfinite(duration) and duration > 0 else None
    page = viewer_page(points, key, activity, error, duration)

    host = f"127.0.0.1:{VIEWER_PORT}"
    path = "/" + secrets.token_urlsafe(24)
    served_at = None

    class ViewerRequest(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def do_GET(self):
            nonlocal served_at
            if self.headers.get("Host") != host or self.path != path:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(page)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Referrer-Policy", "origin")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(page)
            served_at = time.monotonic()

    with HTTPServer(("127.0.0.1", VIEWER_PORT), ViewerRequest) as server:
        server.timeout = 0.3
        opened = subprocess.run(["/usr/local/bin/xdg-open", f"http://{host}{path}"], timeout=4)
        if opened.returncode:
            return
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and (served_at is None or time.monotonic() - served_at < 2):
            server.handle_request()


def route(activity):
    if not KEY_FILE.exists():
        return {"activity": activity, "status": "setup"}
    key = KEY_FILE.read_text().strip()
    cached = read_route_cache(activity)
    usable_cache = cached.get("coordinates") or cached.get("status") == "empty"
    if usable_cache and "replay" in cached and "deviceName" in cached:
        return add_map(cached)

    def use_cached(needs_key=False):
        points = cached.get("coordinates", [])
        if points:
            positions = [points[round(i * (len(points) - 1) / REPLAY_STEPS)]
                         for i in range(REPLAY_STEPS + 1)]
            cached["geometry"] = project(points, positions)
            cached["replayCoordinates"] = positions
        if needs_key:
            cached["replayNeedsKey"] = True
        return add_map(cached)

    try:
        token = token_for(key)
    except HTTPError as error:
        status = "key" if error.code in (400, 401, 403, 404) else "retry"
        if usable_cache:
            return use_cached(needs_key=status == "key")
        return {"activity": activity, "status": status}
    except (OSError, ValueError):
        if usable_cache:
            return use_cached()
        raise
    try:
        messages = fit_messages(activity_fit(activity, token))
        records = messages.get("record_mesgs", [])
    except HTTPError as error:
        if usable_cache:
            return use_cached(needs_key=error.code in (401, 403))
        return {"activity": activity, "status": "missing" if error.code == 404 else "retry"}
    except (OSError, ValueError, BadZipFile):
        if usable_cache:
            return use_cached()
        raise
    replay, positions = activity_replay(records)
    points = coordinates(records)
    geometry = project(points, positions)
    result = {"activity": activity, "status": "ready" if geometry else "empty",
              "geometry": geometry, "replay": replay, "deviceName": device_name(messages), "watchBattery": watch_battery(messages)}
    if geometry:
        result["coordinates"] = points
        result["replayCoordinates"] = positions
    private_write(DATA / "routes" / f"{activity}.json", json.dumps(result, separators=(",", ":")))
    return add_map(result)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("activity", help="Garmin activity ID, month, summary, configure, disconnect, "
                        "configure-google, or open-google")
    parser.add_argument("viewer_activity", nargs="?")
    parser.add_argument("--dates", nargs=3, metavar=("FIRST_DAY", "TODAY", "PRIOR_MONDAY"))
    parser.add_argument("--duration", type=float, help="Activity duration in seconds")
    args = parser.parse_args()
    if args.activity == "lab":
        import sys
        import garmin_lab
        try:
            result = garmin_lab.build(sys.modules[__name__], args.viewer_activity)
        except (ValueError, OSError, TypeError, KeyError, AttributeError):
            result = {"ok": False}
        print(json.dumps(result, separators=(",", ":"), allow_nan=False))
        return
    if args.activity == "month":
        month = args.viewer_activity or ""
        try:
            result = calendar_month(month)
        except (ValueError, OSError, AttributeError):
            result = {"month": month, "ok": False}
        print(json.dumps(result, separators=(",", ":")))
        return
    if args.activity == "summary":
        if not args.dates or not all(args.dates):
            print('{"status":"idle"}')
            return
        try:
            result = summary(*args.dates)
        except ValueError:
            result = {"status": "retry"}
        print(json.dumps(result, separators=(",", ":")))
        return
    if args.activity == "disconnect":
        KEY_FILE.unlink(missing_ok=True)
        refresh_widget()
        return
    if args.activity == "configure-google":
        configure_google()
        return
    if args.activity == "open-google":
        try:
            open_google(args.viewer_activity or "", args.duration)
        except (OSError, subprocess.TimeoutExpired):
            print("No se pudo abrir el visor local.")
        return
    if args.activity == "configure":
        try:
            key = getpass.getpass("Clave personal de Garmin Connect: ").strip()
            if not key:
                return
            token_for(key)
            private_write(KEY_FILE, key)
        except (HTTPError, URLError, OSError, ValueError, EOFError):
            print("No se pudo validar la clave con Garmin.")
        else:
            refresh_widget()
            print("Clave guardada para los datos y las rutas. Vuelve al widget.")
        return
    if not args.activity.isascii() or not args.activity.isdecimal():
        print(json.dumps({"status": "idle", "googleReady": GOOGLE_KEY_FILE.is_file()}))
        return
    try:
        result = route(args.activity)
    except (URLError, OSError, ValueError, BadZipFile):
        result = {"activity": args.activity, "status": "retry"}
    result["googleReady"] = GOOGLE_KEY_FILE.is_file()
    print(json.dumps(result, separators=(",", ":")))


if __name__ == "__main__":
    main()
