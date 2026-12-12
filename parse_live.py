"""Fetch the public live feeds, parse them, and post kind=live.

The schedule zip is read only to name stops and match each run to a direction.
Route shapes are not included. URLs and the token are not printed.
"""
from __future__ import annotations

import csv
import io
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
import zipfile
from collections import defaultdict
from datetime import datetime
from urllib.parse import quote
from zoneinfo import ZoneInfo

from google.transit import gtfs_realtime_pb2

EASTERN = ZoneInfo('America/New_York')
STALE_SECONDS = 180


def _env(name):
    value = (os.environ.get(name) or '').strip()
    if not value:
        print(f'Missing {name}', file=sys.stderr)
        raise SystemExit(1)
    return value


def _urls(text):
    found = []
    for line in text.replace(',', '\n').splitlines():
        item = line.strip()
        if item:
            found.append(item)
    if not found:
        print('No live feed URLs were provided', file=sys.stderr)
        raise SystemExit(1)
    return found


def _slug(route_id, short_name):
    if route_id == 'SI':
        return 'sir'
    return f'{(short_name or route_id).lower()}-train'


def _station_slug(name, stop_id, used):
    text = re.sub(r'\bsq\b', 'square', (name or '').lower())
    text = re.sub(r'[^a-z0-9]+', '-', text).strip('-') or stop_id.lower()
    if text in used:
        text = f'{text}-{stop_id.lower()}'
    used.add(text)
    return text


def _download(url, timeout):
    request = urllib.request.Request(url, headers={'User-Agent': 'USALiveTrainsBridge/1.0'})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read()


def _parent_of(stop_id, parents):
    if not stop_id:
        return ''
    if stop_id in parents:
        return stop_id
    if stop_id[-1] in 'NS' and stop_id[:-1] in parents:
        return stop_id[:-1]
    return ''


def _bearing(trip_id, stop_id):
    text = trip_id or ''
    if '..N' in text:
        return 'N'
    if '..S' in text:
        return 'S'
    if stop_id and stop_id[-1] in 'NS':
        return stop_id[-1]
    return ''


def _clock(unix_time):
    if not unix_time:
        return ''
    moment = datetime.fromtimestamp(int(unix_time), tz=EASTERN)
    hour = moment.strftime('%I').lstrip('0') or '12'
    return f"{hour}:{moment.strftime('%M %p')}"


def _minutes_until(unix_time, now):
    if not unix_time:
        return None
    return max(0, int(round((int(unix_time) - now) / 60)))


def _coordinates(vehicle):
    position = getattr(vehicle, 'position', None)
    if position is None:
        return None, None
    try:
        if not vehicle.HasField('position'):
            return None, None
    except ValueError:
        pass
    latitude = float(getattr(position, 'latitude', 0) or 0)
    longitude = float(getattr(position, 'longitude', 0) or 0)
    if not (40.4 <= latitude <= 41.0 and -74.3 <= longitude <= -73.6):
        return None, None
    return round(latitude, 6), round(longitude, 6)


def _schedule(blob):
    archive = zipfile.ZipFile(io.BytesIO(blob))

    def rows(name):
        with archive.open(name) as handle:
            text = io.TextIOWrapper(handle, encoding='utf-8-sig', newline='')
            yield from csv.DictReader(text)

    parents = {}
    children = {}
    slug_by_parent = {}
    used_slugs = set()
    for row in rows('stops.txt'):
        if row.get('location_type') == '1':
            parents[row['stop_id']] = row['stop_name']
            slug_by_parent[row['stop_id']] = _station_slug(row['stop_name'], row['stop_id'], used_slugs)
        elif row.get('parent_station'):
            children[row['stop_id']] = row['parent_station']

    def parent_of(stop_id):
        if stop_id in parents:
            return stop_id
        return children.get(stop_id, '')

    routes = {}
    for row in rows('routes.txt'):
        short_name = (row.get('route_short_name') or row['route_id']).strip() or row['route_id']
        routes[row['route_id']] = {
            'route_id': row['route_id'],
            'short_name': short_name,
            'long_name': (row.get('route_long_name') or short_name).strip(),
            'color': (row.get('route_color') or '000000').strip() or '000000',
            'text_color': (row.get('route_text_color') or 'FFFFFF').strip() or 'FFFFFF',
            'slug': _slug(row['route_id'], short_name),
        }

    trips = {}
    for row in rows('trips.txt'):
        trips[row['trip_id']] = row
    sequences = defaultdict(list)
    for row in rows('stop_times.txt'):
        if row['trip_id'] not in trips:
            continue
        parent = parent_of(row['stop_id'])
        bucket = sequences[row['trip_id']]
        if parent and (not bucket or bucket[-1] != parent):
            bucket.append(parent)

    lines = defaultdict(list)
    for trip_id, trip in trips.items():
        seq = sequences.get(trip_id) or []
        if len(seq) < 2:
            continue
        key = trip['route_id']
        current = None
        for item in lines[key]:
            if item['direction_id'] == (trip.get('direction_id') or '0'):
                current = item
                break
        if current is None or len(seq) > len(current['stops']):
            if current is not None:
                lines[key].remove(current)
            lines[key].append({
                'direction_id': trip.get('direction_id') or '0',
                'headsign': (trip.get('trip_headsign') or parents.get(seq[-1], '')).strip(),
                'stops': [{'stop_id': stop_id, 'name': parents.get(stop_id, stop_id)} for stop_id in seq],
            })
    names = dict(parents)
    return routes, lines, names, set(parents), slug_by_parent


def _match_direction(parents_in_order, directions):
    best = None
    best_score = 0
    for direction in directions:
        sequence = [stop['stop_id'] for stop in direction.get('stops') or []]
        index = {stop_id: position for position, stop_id in enumerate(sequence)}
        positions = [index[parent] for parent in parents_in_order if parent in index]
        if positions and positions == sorted(positions) and len(positions) > best_score:
            best_score = len(positions)
            best = direction
    return best


def _build_train(vehicle, trip_update, now, parents, names, lines_by_route, routes):
    trip = vehicle.trip
    route = routes.get(trip.route_id)
    line_directions = lines_by_route.get(trip.route_id) or []
    if not route:
        return None
    timestamp = int(vehicle.timestamp or 0)
    age = max(0, int(now - timestamp)) if timestamp else None
    stale = timestamp == 0 or age is None or age > STALE_SECONDS
    raw_status = int(vehicle.current_status or 0)
    reported_parent = _parent_of(vehicle.stop_id, parents)
    if stale:
        status = 'offline'
    elif raw_status == 1:
        status = 'stopped'
    elif raw_status == 2 or (raw_status == 0 and reported_parent):
        status = 'running'
    else:
        status = 'offline'
    bearing = _bearing(trip.trip_id, vehicle.stop_id)
    update_rows = []
    if trip_update is not None:
        for item in trip_update.stop_time_update:
            parent = _parent_of(item.stop_id, parents)
            if not parent:
                continue
            arrival = int(item.arrival.time) if item.HasField('arrival') and item.arrival.time else 0
            departure = int(item.departure.time) if item.HasField('departure') and item.departure.time else 0
            update_rows.append({'parent': parent, 'when': arrival or departure})
    order = []
    for row in update_rows:
        if not order or order[-1] != row['parent']:
            order.append(row['parent'])
    if reported_parent and reported_parent not in order:
        order.insert(0, reported_parent)
    direction = _match_direction(order, line_directions)
    sequence = [stop['stop_id'] for stop in (direction or {}).get('stops') or []]
    index = {stop_id: position for position, stop_id in enumerate(sequence)}
    reported_index = index.get(reported_parent)
    in_transit = raw_status == 2 and not stale
    progress = None
    stop_index = None
    stops_left = None
    location = names.get(reported_parent, '')
    next_parent = ''
    if reported_index is not None and sequence and not stale:
        last_index = len(sequence) - 1
        if in_transit:
            progress_index = max(0, reported_index - 1)
            next_parent = reported_parent
            previous = sequence[progress_index] if progress_index != reported_index else ''
            if previous and previous != next_parent:
                location = f"Between {names.get(previous, previous)} and {names.get(next_parent, next_parent)}"
        else:
            progress_index = reported_index
            if reported_index < last_index:
                next_parent = sequence[reported_index + 1]
        progress = int(round(100 * progress_index / last_index)) if last_index else 100
        stop_index = progress_index + 1
        stops_left = max(0, last_index - progress_index)
    elif reported_parent and not stale and in_transit:
        next_parent = reported_parent
    next_name = names.get(next_parent, '')
    when = 0
    for row in update_rows:
        if next_parent and row['parent'] == next_parent and row['when']:
            when = row['when']
            break
    clock = _clock(when) if not stale else ''
    minutes = _minutes_until(when, now) if when and not stale else None
    if stale:
        progress = None
        stops_left = None
        stop_index = None
    upcoming = []
    started = next_parent == ''
    for row in update_rows:
        if next_parent and not started:
            if row['parent'] != next_parent:
                continue
            started = True
        if not started:
            continue
        if status == 'stopped' and row['parent'] == reported_parent and row['parent'] != next_parent:
            continue
        upcoming.append({
            'parent': row['parent'],
            'name': names.get(row['parent'], row['parent']),
            'clock': _clock(row['when']) if not stale else '',
            'minutes': _minutes_until(row['when'], now) if row['when'] and not stale else None,
            'is_next': len(upcoming) == 0,
        })
    if not upcoming and next_name and not stale:
        upcoming.append({
            'parent': next_parent,
            'name': next_name,
            'clock': clock,
            'minutes': minutes,
            'is_next': True,
        })
    headsign = (direction or {}).get('headsign') or (names.get(sequence[-1], '') if sequence else '')
    from_name = names.get(sequence[0], sequence[0]) if sequence else ''
    to_name = names.get(sequence[-1], sequence[-1]) if sequence else headsign
    key = quote(trip.trip_id or '', safe='')
    latitude, longitude = (None, None) if stale else _coordinates(vehicle)
    return {
        'trip_id': trip.trip_id,
        'url': f'/metro/nyc-subway/trains/{key}/',
        'route_id': trip.route_id,
        'short_name': route['short_name'],
        'color': route['color'],
        'text_color': route['text_color'],
        'line_slug': route['slug'],
        'headsign': headsign,
        'from_name': from_name,
        'to_name': to_name,
        'direction_label': {'N': 'Northbound', 'S': 'Southbound'}.get(bearing, ''),
        'status': status,
        'location': location,
        'here_parent': reported_parent,
        'bearing': bearing,
        'next_stop': next_name,
        'next_clock': clock,
        'stops_left': stops_left,
        'progress': progress,
        'stop_index': stop_index,
        'stop_count': len(sequence),
        'latitude': latitude,
        'longitude': longitude,
        'updated_seconds': age,
        'upcoming': upcoming,
    }


def _station_boards(trains, slug_by_parent):
    grouped = {}
    for train in trains:
        if train['status'] == 'offline' or train.get('bearing') not in ('N', 'S'):
            continue
        hits = []
        for stop in (train.get('upcoming') or [])[:4]:
            slug = slug_by_parent.get(stop.get('parent'))
            if slug:
                hits.append((slug, stop))
        if not hits and train.get('status') == 'stopped':
            slug = slug_by_parent.get(train.get('here_parent'))
            if slug:
                hits.append((slug, {'name': train.get('location') or '', 'clock': '', 'minutes': None}))
        seen = set()
        for slug, hit in hits:
            if slug in seen:
                continue
            seen.add(slug)
            bucket = grouped.setdefault(slug, {'N': [], 'S': []})
            if len(bucket[train['bearing']]) >= 40:
                continue
            bucket[train['bearing']].append({
                'url': train['url'],
                'trip_id': train['trip_id'],
                'short_name': train['short_name'],
                'color': train['color'],
                'text_color': train['text_color'],
                'headsign': train['headsign'],
                'status': train['status'],
                'place': hit.get('name') or '',
                'clock': hit.get('clock') or '',
                'minutes': hit.get('minutes'),
            })
    return {
        slug: {
            'directions': [
                {'id': 'N', 'label': 'Northbound', 'rows': rows['N']},
                {'id': 'S', 'label': 'Southbound', 'rows': rows['S']},
            ],
        }
        for slug, rows in grouped.items()
        if rows['N'] or rows['S']
    }


def _fetch(urls):
    messages = []
    failed = 0
    for url in urls:
        try:
            raw = _download(url, 20)
            message = gtfs_realtime_pb2.FeedMessage()
            message.ParseFromString(raw)
            messages.append(message)
        except Exception:
            failed += 1
    return messages, failed


def _post(url, token, payload):
    body = json.dumps(payload, separators=(',', ':')).encode('utf-8')
    if len(body) > 1536 * 1024:
        print(f'Live payload is too large ({len(body)} bytes)', file=sys.stderr)
        raise SystemExit(1)
    request = urllib.request.Request(
        url,
        data=body,
        method='POST',
        headers={
            'Authorization': f'Bearer {token}',
            'Content-Type': 'application/json',
            'User-Agent': 'USALiveTrainsBridge/1.0',
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            status = response.status
            answer = response.read().decode('utf-8', 'replace')
    except urllib.error.HTTPError as error:
        print(f'live post failed status={error.code}', file=sys.stderr)
        raise SystemExit(1) from None
    except urllib.error.URLError:
        print('live post failed', file=sys.stderr)
        raise SystemExit(1) from None
    print(f'live post {status} trains={len(payload["trains"])} bytes={len(body)}')
    if status >= 300:
        print(answer[:300], file=sys.stderr)
        raise SystemExit(1)


def main():
    ingest = _env('METRO_INGEST_URL')
    token = _env('METRO_INGEST_TOKEN')
    feed_urls = _urls(_env('MTA_RT_URLS'))
    routes, lines, names, parents, slug_by_parent = _schedule(_download(_env('GTFS_SUBWAY_URL'), 120))
    messages, failed = _fetch(feed_urls)
    vehicles = {}
    updates = {}
    for message in messages:
        for entity in message.entity:
            if entity.HasField('vehicle') and entity.vehicle.trip.trip_id:
                vehicles[entity.vehicle.trip.trip_id] = entity.vehicle
            if entity.HasField('trip_update') and entity.trip_update.trip.trip_id:
                updates[entity.trip_update.trip.trip_id] = entity.trip_update
    now = time.time()
    trains = []
    for trip_id, vehicle in vehicles.items():
        train = _build_train(vehicle, updates.get(trip_id), now, parents, names, lines, routes)
        if train:
            trains.append(train)
    rank = {'running': 0, 'stopped': 1, 'offline': 2}
    trains.sort(key=lambda item: (rank.get(item['status'], 9), item['short_name'], item['headsign'], item['trip_id']))
    counts = {'all': len(trains), 'running': 0, 'stopped': 0, 'offline': 0}
    for train in trains:
        counts[train['status']] = counts.get(train['status'], 0) + 1
    payload = {
        'kind': 'live',
        'live': failed < len(feed_urls) and bool(trains),
        'counts': counts,
        'trains': trains,
        'stations': _station_boards(trains, slug_by_parent),
    }
    if failed:
        print(f'{failed} live feed(s) failed', file=sys.stderr)
    _post(ingest, token, payload)


if __name__ == '__main__':
    main()
