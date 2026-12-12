"""Strict event validation shared by Silver and local tests (stdlib only)."""
import json
import re
from datetime import datetime, timezone, timedelta
from decimal import Decimal, InvalidOperation

SOURCE_COLUMNS = ('event_id','order_id','event_timestamp','customer_id','product_id',
                  'product_category','region','sales_channel','quantity','unit_price_inr',
                  'discount_amount_inr','payment_method','payment_status','order_value_inr')
META_COLUMNS = ('replay_run_id','producer_timestamp_utc','schema_version','replay_mode','source_row_number')
EVENT_COLUMNS = SOURCE_COLUMNS + META_COLUMNS
MONEY = {'unit_price_inr':'unit_price_paise','discount_amount_inr':'discount_paise','order_value_inr':'order_value_paise'}
ID_PATTERNS = {'event_id':r'EVT-\d{6}','order_id':r'ORD-\d{6}','customer_id':r'CUS-\d{5}','product_id':r'PRD-[1-5]-\d{3}'}
CATEGORY_CODE = {'Electronics':'1','Apparel':'2','Home and Kitchen':'3','Beauty':'4','Grocery':'5'}
MAX_LONG = 2**63 - 1


def _object(pairs):
    result = {}
    for k,v in pairs:
        if k in result:
            raise ValueError('duplicate JSON key')
        result[k] = v
    return result


def _bad_constant(value):
    raise ValueError('non-standard JSON constant')


def _utc(value):
    if not isinstance(value, str):
        raise ValueError('not a string')
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|\+00:00)", value):
        raise ValueError("not an ISO UTC timestamp")
    dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if dt.utcoffset() != timedelta(0):
        raise ValueError('not UTC')
    return dt.astimezone(timezone.utc)


def classify_payload(raw, key, expected_run, domains):
    """Return (list of validation errors, normalized event or None)."""
    try:
        event = json.loads(bytes(raw).decode('utf-8'), object_pairs_hook=_object,
                           parse_constant=_bad_constant)
    except (TypeError, ValueError, UnicodeError, RecursionError):
        return ['INVALID_JSON'], None
    if not isinstance(event, dict):
        return ['JSON_NOT_OBJECT'], None
    missing = sorted(set(EVENT_COLUMNS) - set(event))
    extra = sorted(set(event) - set(EVENT_COLUMNS))
    if missing or extra:
        return ['MISSING_FIELD:'+k for k in missing] + ['UNEXPECTED_FIELD:'+k for k in extra], None
    errors = []
    for k in EVENT_COLUMNS:
        if k in ('quantity','source_row_number'):
            if type(event[k]) is not int or not 1 <= event[k] <= MAX_LONG:
                errors.append('INVALID_INTEGER:'+k)
        elif not isinstance(event[k], str) or not event[k].strip():
            errors.append('INVALID_STRING:'+k)
    if errors:
        return errors, None
    for k, pattern in ID_PATTERNS.items():
        if not re.fullmatch(pattern, event[k]):
            errors.append('INVALID_IDENTIFIER:'+k)
    for k, allowed in domains.items():
        if event[k] not in allowed:
            errors.append('INVALID_DOMAIN:'+k)
    parts = event['product_id'].split('-')
    if len(parts) != 3 or CATEGORY_CODE.get(event['product_category']) != parts[1]:
        errors.append('PRODUCT_CATEGORY_MISMATCH')
    if event['replay_run_id'] != expected_run:
        errors.append('REPLAY_ID_MISMATCH')
    if event['schema_version'] != '1.0':
        errors.append('INVALID_SCHEMA_VERSION')
    if event['replay_mode'] not in ('normal','anomaly','reliability'):
        errors.append('INVALID_REPLAY_MODE')
    try:
        if bytes(key).decode('utf-8') != event['order_id']:
            errors.append('ORDER_KEY_MISMATCH')
    except (TypeError, ValueError, UnicodeError):
        errors.append('INVALID_ORDER_KEY')
    times = {}
    for src,dst in [('event_timestamp','event_time'),('producer_timestamp_utc','producer_time_utc')]:
        try:
            times[dst] = _utc(event[src])
        except (TypeError, ValueError, OverflowError):
            errors.append('INVALID_TIMESTAMP:'+src)
    paise = {}
    for src,dst in MONEY.items():
        try:
            if not re.fullmatch(r'[0-9]{1,17}\.[0-9]{2}', event[src]):
                raise ValueError('not an exact decimal string')
            v = int(Decimal(event[src])*100)
            if not 0 <= v <= MAX_LONG:
                raise ValueError('outside signed long')
            paise[dst] = v
        except (ValueError, InvalidOperation, OverflowError):
            errors.append('INVALID_MONEY:'+src)
    if len(paise) == 3:
        unit, disc, net = (paise[k] for k in MONEY.values())
        gross = event['quantity'] * unit
        if unit <= 0:
            errors.append('NONPOSITIVE_UNIT_PRICE')
        if gross > MAX_LONG:
            errors.append('GROSS_VALUE_OVERFLOW')
        if disc > gross:
            errors.append('DISCOUNT_EXCEEDS_GROSS')
        if gross-disc != net:
            errors.append('ORDER_VALUE_MISMATCH')
    return (errors, None) if errors else ([], {**event, **times, **paise})
