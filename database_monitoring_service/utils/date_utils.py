# utils/date_utils.py
from datetime import datetime, timedelta, date
from typing import Optional
import calendar
import logging

def parse_date(date_str: str) -> datetime:
    try:
        date_str = date_str.replace('Z', '+00:00')
        try:
            return datetime.fromisoformat(date_str)
        except ValueError:
            pass

        formats = [
            "%Y-%m-%dT%H:%M:%S.%f",
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-d %H:%M:%S",
            "%d-%m-%Y %H:%M:%S",
            "%d/%m/%Y %H:%M:%S",
            "%Y-%m-%d",
            "%d-%m-%Y",
            "%d/%m/%Y"
        ]

        for fmt in formats:
            try:
                return datetime.strptime(date_str, fmt)
            except ValueError:
                continue

        raise ValueError(f"Unable to parse date: {date_str}")
    except Exception as e:
        logging.error(f"Error parsing date '{date_str}': {e}")
        raise

def round_timestamp_to_interval(timestamp: datetime, interval_minutes: int = 15) -> datetime:
    """Round timestamp to nearest interval"""
    total_minutes = timestamp.hour * 60 + timestamp.minute + timestamp.second / 60.0
    rounded_minutes = round(total_minutes / interval_minutes) * interval_minutes
    rounded_hour = int(rounded_minutes // 60)
    rounded_minute = int(rounded_minutes % 60)
   
    rounded_dt = timestamp.replace(
        hour=rounded_hour,
        minute=rounded_minute,
        second=0,
        microsecond=0
    )
   
    if rounded_hour >= 24:
        rounded_dt = rounded_dt + timedelta(days=1)
        rounded_dt = rounded_dt.replace(hour=rounded_hour - 24)
   
    return rounded_dt

def get_date_ranges_for_validation() -> List[Tuple[datetime, datetime]]:
    """
    Generate date ranges for on-demand analysis validation.
    Returns list of (start_datetime, end_datetime) tuples.
    """
    now = datetime.now()
    ranges = []
   
    # 1. Today: 00:00 to now
    today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    ranges.append((today_start, now))
   
    # 2. Yesterday: full day
    yesterday = now - timedelta(days=1)
    yesterday_start = yesterday.replace(hour=0, minute=0, second=0, microsecond=0)
    yesterday_end = yesterday.replace(hour=23, minute=59, second=59, microsecond=999999)
    ranges.append((yesterday_start, yesterday_end))
   
    # 3. Day before yesterday: full day
    day_before_yesterday = now - timedelta(days=2)
    day_before_start = day_before_yesterday.replace(hour=0, minute=0, second=0, microsecond=0)
    day_before_end = day_before_yesterday.replace(hour=23, minute=59, second=59, microsecond=999999)
    ranges.append((day_before_start, day_before_end))
   
    # 4. Additional days from the past week (skip duplicates)
    for days_ago in [3, 4, 5, 6, 7]:
        check_day = now - timedelta(days=days_ago)
        day_start = check_day.replace(hour=0, minute=0, second=0, microsecond=0)
        day_end = check_day.replace(hour=23, minute=59, second=59, microsecond=999999)
       
        if not any(abs((day_start - r[0]).total_seconds()) < 3600 for r in ranges):
            ranges.append((day_start, day_end))
   
    # Log the ranges being used
    logging.info(f"Generated {len(ranges)} date ranges for on-demand validation:")
    for i, (start, end) in enumerate(ranges):
        hours_diff = (end - start).total_seconds() / 3600
        logging.info(f"  Range {i+1}: {start.strftime('%Y-%m-%d %H:%M:%S')} to "
                    f"{end.strftime('%Y-%m-%d %H:%M:%S')} ({hours_diff:.1f} hours)")
   
    return ranges