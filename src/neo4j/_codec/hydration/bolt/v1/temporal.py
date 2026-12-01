# Copyright (c) "Neo4j"
# Neo4j Sweden AB [https://neo4j.com]
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


from datetime import (
    datetime,
    time,
)

from ....._optional_deps import (
    np,
    pd,
)
from .....time import (
    _NANO_SECONDS,
    Date,
    DateTime,
    Duration,
    MAX_YEAR,
    MIN_YEAR,
    Time,
)
from ....packstream import Structure
from ..._common import (
    warn_unsupported_tzinfo_impl,
    warn_variable_offset_tzinfo_impl,
)


ANY_BUILTIN_DATETIME = datetime(1970, 1, 1)


def get_date_unix_epoch():
    return Date(1970, 1, 1)


def get_date_unix_epoch_ordinal():
    return get_date_unix_epoch().to_ordinal()


def get_datetime_unix_epoch_utc():
    from pytz import utc

    return DateTime(1970, 1, 1, 0, 0, 0, utc)


def hydrate_date(days):
    """
    Hydrator for ``Date`` values.

    :param days:
    :returns: Date
    """
    return Date.from_ordinal(get_date_unix_epoch_ordinal() + days)


def dehydrate_date(value):
    """
    Dehydrator for ``date`` values.

    :param value:
    :type value: Date
    :returns:
    """
    return Structure(
        b"D", value.toordinal() - get_date_unix_epoch().toordinal()
    )


def hydrate_time(nanoseconds, tz=None):
    """
    Hydrator for ``Time`` and ``LocalTime`` values.

    :param nanoseconds:
    :param tz:
    :returns: Time
    """
    from pytz import FixedOffset

    seconds, nanoseconds = map(int, divmod(nanoseconds, 1000000000))
    minutes, seconds = map(int, divmod(seconds, 60))
    hours, minutes = map(int, divmod(minutes, 60))
    t = Time(hours, minutes, seconds, nanoseconds)
    if tz is None:
        return t
    tz_offset_minutes, _tz_offset_seconds = divmod(tz, 60)
    zone = FixedOffset(tz_offset_minutes)
    return zone.localize(t)


def dehydrate_time(value):
    """
    Dehydrator for ``time`` values.

    :param value:
    :type value: Time
    :returns:
    """
    if isinstance(value, Time):
        nanoseconds = value.ticks
    elif isinstance(value, time):
        nanoseconds = (
            3600000000000 * value.hour
            + 60000000000 * value.minute
            + 1000000000 * value.second
            + 1000 * value.microsecond
        )
    else:
        raise TypeError("Value must be a neo4j.time.Time or a datetime.time")

    tzinfo = value.tzinfo
    if tzinfo:
        offset = tzinfo.utcoffset(None)
        if offset is None:
            utcoffset_func = tzinfo.utcoffset
            try:
                # TODO: 7.0 - remove backwards compatibility call and raise.
                # Try it the legacy way. This happens to work with pytz, but is
                # not obeying the `tzinfo` API contract as the argument should
                # be a datetime, not a time.
                offset = utcoffset_func(value)
            except Exception:
                pass
            else:
                if offset is not None:
                    warn_variable_offset_tzinfo_impl(tzinfo)
        if offset is None:
            raise ValueError(
                "Bolt protocol does not support time values with tzinfo with "
                f"non-fixed UTC offset: {tzinfo!r} ({type(tzinfo)})"
            ) from None
        if offset.microseconds:
            raise ValueError(
                "Bolt protocol does not support sub-second UTC offsets."
            )
        offset_seconds = offset.days * 86400 + offset.seconds
        return Structure(b"T", nanoseconds, offset_seconds)
    else:
        return Structure(b"t", nanoseconds)


def hydrate_datetime(seconds, nanoseconds, tz=None):
    """
    Hydrator for ``DateTime`` and ``LocalDateTime`` values.

    :param seconds:
    :param nanoseconds:
    :param tz:
    :returns: datetime
    """
    from pytz import (
        FixedOffset,
        timezone,
    )

    minutes, seconds = map(int, divmod(seconds, 60))
    hours, minutes = map(int, divmod(minutes, 60))
    days, hours = map(int, divmod(hours, 24))
    t = DateTime.combine(
        Date.from_ordinal(get_date_unix_epoch_ordinal() + days),
        Time(hours, minutes, seconds, nanoseconds),
    )
    if tz is None:
        return t
    if isinstance(tz, int):
        tz_offset_minutes, _tz_offset_seconds = divmod(tz, 60)
        zone = FixedOffset(tz_offset_minutes)
    else:
        zone = timezone(tz)
    return zone.localize(t)


def dehydrate_datetime(value):
    """
    Dehydrator for ``datetime`` values.

    :param value:
    :type value: datetime or DateTime
    :returns:
    """

    def seconds_and_nanoseconds(dt):
        if isinstance(dt, datetime):
            utc_epoch = datetime(1970, 1, 1)
            t = dt.replace(tzinfo=None) - utc_epoch
            seconds = t.days * 86400 + t.seconds
            nanoseconds = t.microseconds * 1000
            return seconds, nanoseconds
        zone_epoch = DateTime(1970, 1, 1, tzinfo=dt.tzinfo)
        dt_clock_time = dt._to_clock_time()
        zone_epoch_clock_time = zone_epoch._to_clock_time()
        t = dt_clock_time - zone_epoch_clock_time
        return t.seconds, t.nanoseconds

    tz = value.tzinfo
    if tz is None:
        # without time zone
        from pytz import utc

        value = utc.localize(value)
    seconds, nanoseconds = seconds_and_nanoseconds(value)
    return _datetime_structure(value, seconds, nanoseconds, tz)


def _datetime_structure(value, seconds, nanoseconds, tz):
    if tz is None:
        return Structure(b"d", seconds, nanoseconds)
    elif hasattr(tz, "zone") and tz.zone and isinstance(tz.zone, str):
        # with named pytz time zone
        return Structure(b"f", seconds, nanoseconds, tz.zone)
    elif hasattr(tz, "key") and tz.key and isinstance(tz.key, str):
        # with named zoneinfo (Python 3.9+) time zone
        return Structure(b"f", seconds, nanoseconds, tz.key)
    else:
        # with time offset
        offset = tz.utcoffset(None)
        if offset is None:
            # Non-constant offset, but we don't have explicit handling for this
            # tzinfo implementation => we cannot extract the time zone name
            warn_unsupported_tzinfo_impl(tz)
            offset = tz.utcoffset(value)
            if offset is None:
                raise ValueError(
                    f"tzinfo {tz!r} was unable to produce a UTC offset given "
                    f"the datetime {value!r}. Therefore, serialization of "
                    "this datetime is not possible."
                )
        if offset.microseconds:
            raise ValueError(
                "Bolt protocol does not support sub-second UTC offsets."
            )
        offset_seconds = offset.days * 86400 + offset.seconds
        return Structure(b"F", seconds, nanoseconds, offset_seconds)


if np is not None:
    _NP_YEAR_MAX = np.datetime64(MAX_YEAR + 1 - 1970, "Y")
    _NP_YEAR_MIN = np.datetime64(MIN_YEAR - 1970, "Y")
    _NP_YEAR_DTYPE = np.dtype("datetime64[Y]")

    def dehydrate_np_datetime(value):
        """
        Dehydrator for ``numpy.datetime64`` values.

        :param value:
        :type value: numpy.datetime64
        :returns:
        """
        if np.isnat(value):
            return None
        if not _NP_YEAR_MIN <= value.astype(_NP_YEAR_DTYPE) < _NP_YEAR_MAX:
            # While we could encode years outside the range, they would fail
            # when retrieved from the database.
            raise ValueError(
                f"Year out of range ({MIN_YEAR:d}..{MAX_YEAR:d}) found {value}"
            )
        seconds = value.astype(np.dtype("datetime64[s]")).astype(np.int64)
        nanoseconds = (
            value.astype(np.dtype("datetime64[ns]")).astype(np.int64)
            % _NANO_SECONDS
        )
        return _datetime_structure(value, seconds, nanoseconds, None)


if pd is not None:

    def dehydrate_pandas_datetime(value):
        """
        Dehydrator for ``pandas.Timestamp`` values.

        :param value:
        :type value: pandas.Timestamp
        :returns:
        """
        if not MIN_YEAR <= value.year <= MAX_YEAR:
            # While we could encode years outside the range, they would fail
            # when retrieved from the database.
            # At the time of writing, pandas itself restricts the years to this
            # range. However, this might change in the future without it being
            # a breaking change.
            raise ValueError(
                f"Year out of range ({MIN_YEAR:d}..{MAX_YEAR:d}) found {value}"
            )
        tz = value.tzinfo
        if tz is not None:
            value = value.tz_localize(None)
        local_epoch = pd.Timestamp(1970, 1, 1)
        t = value - local_epoch
        seconds = t.days * 86400 + t.seconds
        nanoseconds = t.microseconds * 1000 + t.nanoseconds
        return _datetime_structure(value, seconds, nanoseconds, tz)


def hydrate_duration(months, days, seconds, nanoseconds):
    """
    Hydrator for ``Duration`` values.

    :param months:
    :param days:
    :param seconds:
    :param nanoseconds:
    :returns: ``duration`` namedtuple
    """
    return Duration(
        months=months, days=days, seconds=seconds, nanoseconds=nanoseconds
    )


def dehydrate_duration(value):
    """
    Dehydrator for ``duration`` values.

    :param value:
    :type value: Duration
    :returns:
    """
    return Structure(
        b"E", value.months, value.days, value.seconds, value.nanoseconds
    )


def dehydrate_timedelta(value):
    """
    Dehydrator for ``timedelta`` values.

    :param value:
    :type value: timedelta
    :returns:
    """
    months = 0
    days = value.days
    seconds = value.seconds
    nanoseconds = 1000 * value.microseconds
    return Structure(b"E", months, days, seconds, nanoseconds)


if np is not None:
    _NUMPY_DURATION_NS_FALLBACK = object()
    _NUMPY_DURATION_UNITS = {
        "Y": "years",
        "M": "months",
        "W": "weeks",
        "D": "days",
        "h": "hours",
        "m": "minutes",
        "s": "seconds",
        "ms": "milliseconds",
        "us": "microseconds",
        "ns": "nanoseconds",
        "ps": _NUMPY_DURATION_NS_FALLBACK,
        "fs": _NUMPY_DURATION_NS_FALLBACK,
        "as": _NUMPY_DURATION_NS_FALLBACK,
    }

    def dehydrate_np_timedelta(value):
        """
        Dehydrator for ``numpy.timedelta64`` values.

        :param value:
        :type value: numpy.timedelta64
        :returns:
        """
        if np.isnat(value):
            return None
        unit, step_size = np.datetime_data(value)
        numer = int(value.astype(np.int64))
        try:
            kwarg = _NUMPY_DURATION_UNITS[unit]
        except KeyError:
            raise TypeError(
                f"Unsupported numpy.timedelta64 unit: {unit!r}"
            ) from None
        if kwarg is _NUMPY_DURATION_NS_FALLBACK:
            nanoseconds = value.astype("timedelta64[ns]").astype(np.int64)
            return dehydrate_duration(Duration(nanoseconds=nanoseconds))
        return dehydrate_duration(Duration(**{kwarg: numer * step_size}))


if pd is not None:

    def dehydrate_pandas_timedelta(value):
        """
        Dehydrator for ``pandas.Timedelta`` values.

        :param value:
        :type value: pandas.Timedelta
        :returns:
        """
        return dehydrate_duration(Duration(nanoseconds=value.value))
