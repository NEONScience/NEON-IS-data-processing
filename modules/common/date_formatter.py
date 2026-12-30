#!/usr/bin/env python3
from datetime import datetime


def get_format() -> str:
    return '%Y-%m-%dT%H:%M:%SZ'

def get_format_daily() -> str:
    return '%Y-%m-%d'

def to_string(dt: datetime) -> str:
    """
    Convert a datetime object to formatted string.

    :param dt: The datetime object.
    :return: A formatted date.
    """
    return dt.strftime(get_format())


def to_datetime(dt: str) -> datetime:
    """
    Convert a formatted date string to a datetime object.

    :param dt: A formatted date and time string.
    :return: A datetime object representing the date.
    """
    for date_format in (get_format(), '%Y-%m-%dT%H:%MZ', '%Y-%m-%dT%HZ', get_format_daily()):
        try:
            return datetime.strptime(dt, date_format)
        except ValueError:
            continue
    raise ValueError(f'Unsupported date format: {dt!r}')
