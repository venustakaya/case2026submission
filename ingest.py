"""Validate and ingest the assessment CSV into a working copy of courses.db."""
import argparse
import csv
import json
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from pathlib import Path

FIELDS = ('enrollment_id', 'participant_id', 'participant_name', 'course_id',
          'course_date', 'amount', 'subsidy', 'credits_used')
FORMATS = ('%Y-%m-%d', '%d/%m/%Y', '%d-%m-%Y', '%Y/%m/%d', '%d %b %Y')

def parse_date(value):
    for fmt in FORMATS:
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            pass
    raise ValueError('INVALID_DATE')

def money(value):
    try:
        number = Decimal(value)
        if not number.is_finite() or number < 0 or number != number.quantize(Decimal('0.01')):
            raise ValueError('INVALID_MONEY')
        result = float(number)
        if result == float('inf'):
            raise ValueError('INVALID_MONEY')
        return number
    except (InvalidOperation, OverflowError):
        raise ValueError('INVALID_MONEY') from None

def validate(row, courses, min_date, max_date):
    if None in row or any(row.get(k) is None for k in FIELDS):
        raise ValueError('INVALID_ROW_SHAPE')
    values = {k: row[k].strip() for k in FIELDS}
    try:
        eid, cid = int(values['enrollment_id']), int(values['course_id'])
    except ValueError:
        raise ValueError('INVALID_ID') from None
    if not 0 < eid <= 2**63 - 1 or not 0 < cid <= 2**63 - 1:
        raise ValueError('INVALID_ID')
    if cid not in courses:
        raise ValueError('UNKNOWN_COURSE')
    if not values['participant_id'] or not values['participant_name']:
        raise ValueError('MISSING_PARTICIPANT')
    dt = parse_date(values['course_date'])
    if not min_date <= dt <= max_date:
        raise ValueError('DATE_OUTSIDE_POLICY')
    amount, subsidy, credits = [money(values[k]) for k in FIELDS[-3:]]
    if subsidy + credits > amount:
        raise ValueError('FUNDING_EXCEEDS_AMOUNT')
    return (eid, values['participant_id'], values['participant_name'], cid,
            dt.isoformat(), float(amount), float(subsidy), float(credits))

def ingest(csv_path, db_path, min_date=date(2000, 1, 1), max_date=date(2100, 12, 31)):
    if min_date > max_date:
        raise ValueError('Invalid date policy')
    if not Path(db_path).is_file():
        raise FileNotFoundError(db_path)
    # Hash and parse the same immutable input bytes.
    import io
    raw = Path(csv_path).read_bytes()
    batch = sha256(raw).hexdigest()
    reader = csv.DictReader(io.StringIO(raw.decode('utf-8-sig'), newline=''))
    if reader.fieldnames != list(FIELDS):
        raise ValueError('Unexpected CSV header')
    counts = Counter()
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute('BEGIN IMMEDIATE')
        courses = {r[0] for r in conn.execute('SELECT course_id FROM courses')}
        conn.execute('CREATE TABLE IF NOT EXISTS ingestion_audit (batch_hash TEXT, row_number INTEGER, raw_json TEXT NOT NULL, status TEXT NOT NULL, reason TEXT, PRIMARY KEY(batch_hash,row_number))')
        conn.execute('CREATE INDEX IF NOT EXISTS ix_enrollments_history ON enrollments(participant_id,course_id,course_date)')
        for row_number, row in enumerate(reader, start=2):
            counts['read'] += 1
            if conn.execute('SELECT 1 FROM ingestion_audit WHERE batch_hash=? AND row_number=?', (batch,row_number)).fetchone():
                counts['replayed'] += 1
                continue
            status, reason = 'accepted', None
            try:
                record = validate(row, courses, min_date, max_date)
                existing = conn.execute('SELECT '+','.join(FIELDS)+' FROM enrollments WHERE enrollment_id=?', (record[0],)).fetchone()
                if existing is not None:
                    if existing != record:
                        raise ValueError('CONFLICTING_ENROLLMENT_ID')
                    status = 'duplicate'
                else:
                    conn.execute('INSERT INTO enrollments ('+','.join(FIELDS)+') VALUES (?,?,?,?,?,?,?,?)', record)
            except ValueError as exc:
                status, reason = 'quarantined', str(exc)
            conn.execute('INSERT INTO ingestion_audit VALUES (?,?,?,?,?)', (batch,row_number,json.dumps(row,ensure_ascii=False),status,reason))
            counts[status] += 1
        counts['name_conflicts'] = conn.execute('SELECT COUNT(*) FROM (SELECT participant_id FROM enrollments GROUP BY participant_id HAVING COUNT(DISTINCT participant_name)>1)').fetchone()[0]
    return dict(counts)

if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--csv', required=True)
    p.add_argument('--db', required=True)
    p.add_argument('--min-date', type=date.fromisoformat, default=date(2000,1,1))
    p.add_argument('--max-date', type=date.fromisoformat, default=date(2100,12,31))
    args = p.parse_args()
    print(json.dumps(ingest(args.csv,args.db,args.min_date,args.max_date),indent=2))
