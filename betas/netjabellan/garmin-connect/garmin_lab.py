"""Experimental, read-only 28-day analysis for the Garmin widget."""
from datetime import date, timedelta
from statistics import median, correlation
from bisect import bisect_left
import math
import json


def splits(api, token, activity):
    key = str(int(activity['activityId']))
    path = api.DATA / 'splits' / (key + '.json')
    if path.exists():
        return json.loads(path.read_text())
    records = api.fit_records(api.activity_fit(key, token, timeout=7))
    dist, times = [], []
    for r in records:
        x, t = r.get('distance'), r.get('timestamp')
        if x is not None and t and (not dist or (x > dist[-1] and t.timestamp() > times[-1])):
            dist.append(x)
            times.append(t.timestamp())
    result = {}
    for km in (1, 5, 10):
        best = math.inf
        for i, x in enumerate(dist):
            end = x + km * 1000
            j = bisect_left(dist, end)
            if j == len(dist):
                break
            fraction = (end - dist[j-1]) / (dist[j] - dist[j-1])
            best = min(best, times[j-1] + fraction * (times[j] - times[j-1]) - times[i])
        if math.isfinite(best):
            result[str(km)] = round(best)
    api.private_write(path, json.dumps(result))
    return result


def maps(api, items):
    groups = []
    for a in items:
        points = api.read_route_cache(str(a['activityId'])).get('coordinates') or []
        if len(points) < 2:
            continue
        points = [(y*180/2**31, x*180/2**31) for y,x in points]
        lat, lon = points[0]
        group = next((g for g in groups if math.hypot(lat-g[0], (lon-g[1])*math.cos(math.radians(lat))) < .45), None)
        if group is None:
            group = [lat, lon, [], a['startTimeLocal'][:10]]
            groups.append(group)
        group[2].append([((x-group[1])*math.cos(math.radians(lat)), group[0]-y) for y,x in points])
    result = []
    for _, _, tracks, stamp in groups:
        xs, ys = zip(*(p for track in tracks for p in track))
        cx, cy = (max(xs)+min(xs))/2, (max(ys)+min(ys))/2
        scale = max((max(xs)-min(xs))/300, (max(ys)-min(ys))/152, .00001)
        lines = []
        for track in tracks:
            projected = [((x-cx)/scale, (y-cy)/scale) for x,y in track]
            lines.append([[round(x,1),round(y,1)] for x,y in api.simplify(projected)])
        result.append(dict(date=stamp, lines=lines))
    return sorted(result, key=lambda g: -len(g['lines']))[:5]


def build(api, today):
    end = date.fromisoformat(today)
    dates = [(end-timedelta(days=i)).isoformat() for i in reversed(range(28))]
    token = api.token_for(api.KEY_FILE.read_text().strip())
    def get(path):
        try:
            return json.loads(api.request(path, 'Bearer '+token, timeout=9, accept='application/json'))
        except (ValueError, OSError):
            return None
    query = '?startDate='+dates[0]+'&endDate='+today
    paths = ['/usersummary-service/v2/dailysummaries'+query,
             '/sleep-service/sleep/dailySleepSummariesByDate'+query,
             '/activitylist-service/activities/search/activities'+query+'&start=0&limit=99',
             '/metrics-service/metrics/maxmet/daily/'+dates[0]+'/'+today]
    with api.ThreadPoolExecutor(4) as pool:
        daily, nights, activities, fitness = pool.map(get, paths)
    if not daily or activities is None:
        return {'ok': False}
    days = {d['calendarDate']: d for d in daily['data']}
    sleep = {n['calendarDate']: n['sleepTimeSeconds']/60 for n in nights or [] if n.get('sleepTimeSeconds')}
    rest = {k:d.get('heartRate',{}).get('restingValue') for k,d in days.items()}
    pulses = [v for k,v in rest.items() if k != today and v and v>0]
    steps = [days.get(k,{}).get('movement',{}).get('steps',{}) for k in dates]
    streak = 0
    for s in reversed(steps if (steps[-1].get('value') or 0) >= (steps[-1].get('goal') or math.inf) else steps[:-1]):
        if not s.get('goal') or (s.get('value') or 0)<s['goal']:
            break
        streak += 1
    load = []
    for k in dates:
        m = days.get(k,{}).get('intensityMinutes') or {}
        load.append(m['moderate']+2*m['vigorous'] if m.get('moderate') is not None and m.get('vigorous') is not None else -1)
    vo = sorted((v['generic']['calendarDate'], v['generic'].get('vo2MaxPreciseValue') or v['generic'].get('vo2MaxValue')) for v in fitness or [] if v.get('generic'))
    vo = [v for _,v in vo if v and v>0]
    marks, pairs = [], {}
    runs = [a for a in activities if a['activityType']['typeKey'] in ('running','trail_running','treadmill_running')]
    for a in runs[:6]:
        try:
            marks.append(splits(api, token, a))
        except (ValueError, OSError, KeyError):
            pass
    for a in activities:
        k = a['startTimeLocal'][:10]
        sport = a['activityType']['typeKey']
        if k in sleep and a.get('movingDuration') and (a.get('distance') or 0)>=1000:
            pairs.setdefault(sport, []).append((sleep[k], a['distance']/a['movingDuration']*3.6))
    sport, samples = max(pairs.items(), key=lambda p:len(p[1]), default=('',[]))
    r = None
    if len(samples)>=5:
        try:
            r = round(correlation(*zip(*samples)),2)
        except ValueError:
            pass
    return dict(ok=True, date=today, pulse=median(pulses) if len(pulses)>=5 else None,
                load=load, streak=streak, vo=vo, partial=len(activities)>=99,
                longest=max([a.get('distance') or 0 for a in activities],default=0),
                runs=len(marks), marks=[dict(km=k, seconds=min(m[k] for m in marks if k in m))
                    for k in ('1','5','10') if any(k in m for m in marks)],
                sport={'walking':'Caminata','running':'Carrera','hiking':'Senderismo'}.get(sport,sport),
                count=len(samples), corr=r, groups=maps(api,activities))
