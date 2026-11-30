"""Independent correctness oracle for tests ONLY; never used by an ETL pipeline."""
from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
import re

LINE = re.compile(r'^([^ ]+) [^ ]+ [^ ]+ \[([^\]]+)\] "([^"]*)" ([0-9]{3})(?: ([0-9]{1,15}|-))? *$')
REQUEST = re.compile(r'^([A-Z]+) (.*?)(?: (HTTP/[0-9.]+))?$')
STAMP = re.compile(r'^[0-9]{2}/[A-Z][a-z]{2}/[1-9][0-9]{3}:[0-9]{2}:[0-9]{2}:[0-9]{2} [+-][0-9]{4}$')
MONTHS = {m: i for i, m in enumerate(('Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'), 1)}


def parse(line: str):
    if '\x00' in line or '\x01' in line:
        return None
    m = LINE.fullmatch(line)
    if not m:
        return None
    host, stamp, request, status, size = m.groups()
    request_match = REQUEST.fullmatch(request)
    if not STAMP.fullmatch(stamp) or not request_match:
        return None
    try:
        day, month, rest = stamp.split('/')
        year, hour, minute, second = rest.split(' ')[0].split(':')
        ts = datetime(int(year), MONTHS[month], int(day), int(hour), int(minute), int(second))
    except (KeyError, ValueError):
        return None
    path = request_match.group(2)
    return host, ts.date(), ts.hour, path, int(status), 0 if size in (None, '-') else int(size)


def expected(lines: Iterable[str]):
    q1 = defaultdict(lambda: [0, 0])
    q2 = defaultdict(lambda: [0, 0, set()])
    q3 = defaultdict(lambda: [0, 0, set()])
    records = malformed = 0
    for records, line in enumerate(lines, 1):
        row = parse(line)
        if row is None:
            malformed += 1
            continue
        host, date, hour, path, status, size = row
        daily = q1[date, status]
        daily[0] += 1
        daily[1] += size
        resource = q2[path]
        resource[0] += 1
        resource[1] += size
        resource[2].add(host)
        hourly = q3[date, hour]
        hourly[1] += 1
        if 400 <= status <= 599:
            hourly[0] += 1
            hourly[2].add(host)
    return {
        'records': records,
        'malformed': malformed,
        'q1': sorted((d, s, *values) for (d, s), values in q1.items()),
        'q2': sorted(((p, n, size, len(hosts)) for p, (n, size, hosts) in q2.items()), key=lambda r: (-r[1], r[0]))[:20],
        'q3': sorted((d, h, err, total, (Decimal(err) / total).quantize(Decimal('0.000001'), rounding=ROUND_HALF_UP), len(hosts))
                     for (d, h), (err, total, hosts) in q3.items()),
    }


def edge_lines():
    def line(host='a', stamp='01/Jul/1995:00:00:00', request='GET /shared HTTP/1.0', status=200, size='10'):
        return f'{host} - - [{stamp} -0400] "{request}" {status}' + (f' {size}' if size is not None else '')
    lines = [
        line(), line(), line(host='b', status=400, size='-'),
        line(status=599, size=None), line(status=399), line(status=600),
        line(stamp='01/Jul/1995:01:00:00', request='GET /zero-errors', size='0'),
        line(stamp='29/Feb/2000:23:59:59', request='HEAD /leap HTTP/1.1'),
        line(stamp='29/Feb/1996:00:00:00'),
        line(stamp='29/Feb/1900:00:00:00'), line(stamp='31/Apr/1995:00:00:00'),
        line(stamp='31/Feb/1995:00:00:00'), line(stamp='01/Jul/1995:24:00:00'),
        line(stamp='00/Jul/1995:00:00:00'), line(stamp='01/Bad/1995:00:00:00'),
        line(stamp='01/Jul/1995:00:60:00'), line(stamp='01/Jul/1995:00:00:60'),
        line(request='GET /has spaces~|~and\ttab HTTP/1.0'),
        line(host='CaseHost', request='GET /case'), line(host='casehost', request='GET /case'),
        line(request='POST /caf\xe9 HTTP/1.0', size='999999999999999'),
        line(request='GET /bad\x01control HTTP/1.0'), line(request='GET /bad\x00control HTTP/1.0'),
        line(size='not-a-number'), line(size='1000000000000000'),
        '', 'malformed line', line(request='get /lowercase'), line(request='GET /embedded"quote'),
    ]
    # More than 20 equal-count paths tests LIMIT and the deterministic tie-break.
    lines += [line(request=f'GET /tied/{i:02d} HTTP/1.0') for i in reversed(range(25))]
    return lines
