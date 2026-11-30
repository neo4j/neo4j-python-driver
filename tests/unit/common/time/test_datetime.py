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


from __future__ import annotations

import copy
import itertools
import operator
import pickle
import zoneinfo
from datetime import (  # noqa: N811
    datetime,
    timedelta,
    timezone as datetime_timezone,
    tzinfo as datetime_tzinfo,
    UTC as datetime_timezone_utc,
)

import pytest
from pytz import (
    BaseTzInfo,
    FixedOffset,
    timezone,
    utc,
)

from neo4j.time import (
    _ClockTime,
    DateTime,
    Duration,
    MAX_YEAR,
    MIN_YEAR,
)
from neo4j.time._arithmetic import (
    nano_add,
    nano_div,
)

from ...._time_warnings import (
    maybe_unsupported_tzinfo_warning,
    unsupported_tzinfo_warning,
)


timezone_us_eastern = timezone("US/Eastern")
timezone_london = timezone("Europe/London")
timezone_berlin = timezone("Europe/Berlin")
timezone_utc = timezone("UTC")
timezone_utc_p2h = FixedOffset(120)
zoneinfo_berlin = zoneinfo.ZoneInfo("Europe/Berlin")
datetime_timezone_p2h = datetime_timezone(timedelta(hours=2))
datetime_timezone_p1s = datetime_timezone(timedelta(seconds=1))


def make_datetime(y, mo, d, h, m, s, ns, tz):
    with maybe_unsupported_tzinfo_warning(tz):
        return DateTime(y, mo, d, h, m, s, ns, tzinfo=tz)


def make_reduce_datetimes():
    return (
        DateTime(2023, 12, 7, 12, 34, 56, 123456789),
        DateTime(2018, 10, 1, 12, 34, 56, 123456789, tzinfo=FixedOffset(754)),
        DateTime(2018, 10, 1, 12, 34, 56, 123456789, tzinfo=FixedOffset(-754)),
        DateTime(2019, 10, 30, 7, 54, 2, 129790999, tzinfo=timezone_utc),
        timezone_berlin.localize(DateTime(2022, 3, 27, 1, 30)),
        timezone_berlin.localize(DateTime(2022, 3, 27, 3, 30)),
    )


class TestDateTime:
    @pytest.mark.parametrize("args", ((0, 0, 0), (0, 0, 0, 0, 0, 0, 0)))
    def test_zero(self, args) -> None:
        t = DateTime(*args)
        assert t.year == 0
        assert t.month == 0
        assert t.day == 0
        assert t.hour == 0
        assert t.minute == 0
        assert t.second == 0
        assert t.nanosecond == 0

    def test_non_zero_naive(self) -> None:
        t = DateTime(2018, 4, 26, 23, 0, 17, 914390409)
        assert t.year == 2018
        assert t.month == 4
        assert t.day == 26
        assert t.hour == 23
        assert t.minute == 0
        assert t.second == 17
        assert t.nanosecond == 914390409

    def test_year_lower_bound(self) -> None:
        with pytest.raises(ValueError):
            _ = DateTime(MIN_YEAR - 1, 1, 1, 0, 0, 0)

    def test_year_upper_bound(self) -> None:
        with pytest.raises(ValueError):
            _ = DateTime(MAX_YEAR + 1, 1, 1, 0, 0, 0)

    def test_month_lower_bound(self) -> None:
        with pytest.raises(ValueError):
            _ = DateTime(2000, 0, 1, 0, 0, 0)

    def test_month_upper_bound(self) -> None:
        with pytest.raises(ValueError):
            _ = DateTime(2000, 13, 1, 0, 0, 0)

    def test_day_zero(self) -> None:
        with pytest.raises(ValueError):
            _ = DateTime(2000, 1, 0, 0, 0, 0)

    def test_day_30_of_29_day_month(self) -> None:
        with pytest.raises(ValueError):
            _ = DateTime(2000, 2, 30, 0, 0, 0)

    def test_day_32_of_31_day_month(self) -> None:
        with pytest.raises(ValueError):
            _ = DateTime(2000, 3, 32, 0, 0, 0)

    def test_day_31_of_30_day_month(self) -> None:
        with pytest.raises(ValueError):
            _ = DateTime(2000, 4, 31, 0, 0, 0)

    def test_day_29_of_28_day_month(self) -> None:
        with pytest.raises(ValueError):
            _ = DateTime(1999, 2, 29, 0, 0, 0)

    def test_last_day_of_month(self) -> None:
        t = DateTime(2000, 1, -1, 0, 0, 0)
        assert t.year == 2000
        assert t.month == 1
        assert t.day == 31

    def test_today(self) -> None:
        t = DateTime.today()
        assert t.year == 1970
        assert t.month == 1
        assert t.day == 1
        assert t.hour == 12
        assert t.minute == 34
        assert t.second == 56
        assert t.nanosecond == 789000001

    def test_now_without_tz(self) -> None:
        t = DateTime.now()
        assert t.year == 1970
        assert t.month == 1
        assert t.day == 1
        assert t.hour == 12
        assert t.minute == 34
        assert t.second == 56
        assert t.nanosecond == 789000001
        assert t.tzinfo is None

    def test_now_with_tz(self) -> None:
        t = DateTime.now(timezone_us_eastern)
        assert t.year == 1970
        assert t.month == 1
        assert t.day == 1
        assert t.hour == 7
        assert t.minute == 34
        assert t.second == 56
        assert t.nanosecond == 789000001
        assert t.utcoffset() == timedelta(seconds=-18000)
        assert t.dst() == timedelta()
        assert t.tzname() == "EST"

    def test_now_with_utc_tz(self) -> None:
        t = DateTime.now(timezone_utc)
        assert t.year == 1970
        assert t.month == 1
        assert t.day == 1
        assert t.hour == 12
        assert t.minute == 34
        assert t.second == 56
        assert t.nanosecond == 789000001
        assert t.utcoffset() == timedelta(seconds=0)
        assert t.dst() == timedelta()
        assert t.tzname() == "UTC"

    def test_now_with_timezone_utc_tz(self) -> None:
        # not fully supported tzinfo implementation
        tz = datetime_timezone_utc
        with unsupported_tzinfo_warning(tz):
            t = DateTime.now(tz)
        assert t.year == 1970
        assert t.month == 1
        assert t.day == 1
        assert t.hour == 12
        assert t.minute == 34
        assert t.second == 56
        assert t.nanosecond == 789000001
        assert t.utcoffset() == timedelta(seconds=0)
        assert t.dst() is None
        assert t.tzname() == "UTC"

    def test_now_with_zoneinfo_utc_tz(self) -> None:
        tz = zoneinfo.ZoneInfo("UTC")
        with unsupported_tzinfo_warning(tz):
            t = DateTime.now(tz)
        assert t.year == 1970
        assert t.month == 1
        assert t.day == 1
        assert t.hour == 12
        assert t.minute == 34
        assert t.second == 56
        assert t.nanosecond == 789000001
        assert t.utcoffset() == timedelta(seconds=0)
        assert t.dst() == timedelta(seconds=0)
        assert t.tzname() == "UTC"

    def test_utc_now(self) -> None:
        t = DateTime.utc_now()
        assert t.year == 1970
        assert t.month == 1
        assert t.day == 1
        assert t.hour == 12
        assert t.minute == 34
        assert t.second == 56
        assert t.nanosecond == 789000001
        assert t.tzinfo is None

    @pytest.mark.parametrize(
        ("tz", "expected"),
        (
            (None, (1970, 1, 1, 0, 0, 0, 0)),
            (timezone_utc, (1970, 1, 1, 0, 0, 0, 0)),
            (datetime_timezone_utc, (1970, 1, 1, 0, 0, 0, 0)),
            (FixedOffset(60), (1970, 1, 1, 1, 0, 0, 0)),
            (datetime_timezone(timedelta(hours=1)), (1970, 1, 1, 1, 0, 0, 0)),
            (timezone_us_eastern, (1969, 12, 31, 19, 0, 0, 0)),
        ),
    )
    def test_from_timestamp(self, tz, expected) -> None:
        with maybe_unsupported_tzinfo_warning(tz):
            t = DateTime.from_timestamp(0, tz=tz)
        assert t.year_month_day == expected[:3]
        assert t.hour_minute_second_nanosecond == expected[3:]
        assert str(t.tzinfo) == str(tz)

    def test_from_overflowing_timestamp(self) -> None:
        with pytest.raises(ValueError):
            _ = DateTime.from_timestamp(999999999999999999)

    def test_from_timestamp_with_tz(self) -> None:
        t = DateTime.from_timestamp(0, timezone_us_eastern)
        assert t.year == 1969
        assert t.month == 12
        assert t.day == 31
        assert t.hour == 19
        assert t.minute == 0
        assert t.second == 0
        assert t.nanosecond == 0
        assert t.utc_offset() == timedelta(seconds=-18000)
        assert t.dst() == timedelta()
        assert t.tzname() == "EST"

    def test_conversion_to_t(self) -> None:
        dt = DateTime(2018, 4, 26, 23, 0, 17, 914390409)
        with pytest.warns(DeprecationWarning, match="ClockTime"):
            t = dt.to_clock_time()
        assert t == _ClockTime(63660380417, 914390409)

    def test_add_timedelta(self) -> None:
        dt1 = DateTime(2018, 4, 26, 23, 0, 17, 914390409)
        delta = timedelta(days=1)
        dt2 = dt1 + delta
        assert dt2 == DateTime(2018, 4, 27, 23, 0, 17, 914390409)

    @pytest.mark.parametrize("dt_cls", (DateTime, datetime))
    def test_add_timedelta_zone(self, dt_cls) -> None:
        dt1 = timezone_berlin.localize(
            dt_cls(2026, 10, 25, 2, 30, 0, 0), is_dst=True
        )
        delta = timedelta(hours=1)
        dt2 = dt1 + delta
        assert dt2.year == 2026
        assert dt2.month == 10
        assert dt2.day == 25
        assert dt2.hour == 3
        assert dt2.minute == 30
        assert dt2.second == 0
        assert dt2.utcoffset() == timedelta(hours=2)
        assert dt2 == timezone_berlin.localize(
            dt_cls(2026, 10, 25, 2, 30, 0, 0), is_dst=False
        )

    @pytest.mark.parametrize("dt_cls", (DateTime, datetime))
    def test_pytz_normalize(self, dt_cls) -> None:
        dt1 = timezone_berlin.localize(
            dt_cls(2026, 10, 25, 2, 30, 0, 0), is_dst=True
        )
        delta = timedelta(hours=1)
        dt2 = timezone_berlin.normalize(dt1 + delta)
        assert dt2.year == 2026
        assert dt2.month == 10
        assert dt2.day == 25
        assert dt2.hour == 2
        assert dt2.minute == 30
        assert dt2.second == 0
        assert dt2.utcoffset() == timedelta(hours=1)
        assert dt2 == timezone_berlin.localize(
            dt_cls(2026, 10, 25, 2, 30, 0, 0), is_dst=False
        )

    def test_subtract_datetime_1(self) -> None:
        dt1 = DateTime(2018, 4, 26, 23, 0, 17, 914390409)
        dt2 = DateTime(2018, 1, 1, 0, 0, 0)
        t = dt1 - dt2

        assert t == Duration(months=3, days=25, hours=23, seconds=17.914390409)
        assert t == Duration(
            months=3, days=25, hours=23, seconds=17, nanoseconds=914390409
        )

    def test_subtract_datetime_2(self) -> None:
        dt1 = DateTime(2018, 4, 1, 23, 0, 17, 914390409)
        dt2 = DateTime(2018, 1, 26, 0, 0, 0)
        t = dt1 - dt2
        assert t == Duration(
            months=3, days=-25, hours=23, seconds=17.914390409
        )
        assert t == Duration(
            months=3, days=-25, hours=23, seconds=17, nanoseconds=914390409
        )

    def test_subtract_native_datetime_1(self) -> None:
        dt1 = DateTime(2018, 4, 26, 23, 0, 17, 914390409)
        dt2 = datetime(2018, 1, 1, 0, 0, 0)
        t = dt1 - dt2
        assert t == timedelta(days=115, hours=23, seconds=17.914390409)

    def test_subtract_native_datetime_2(self) -> None:
        dt1 = DateTime(2018, 4, 1, 23, 0, 17, 914390409)
        dt2 = datetime(2018, 1, 26, 0, 0, 0)
        t = dt1 - dt2
        assert t == timedelta(days=65, hours=23, seconds=17.914390409)

    @pytest.mark.parametrize(
        ("dt_early", "delta", "dt_late"),
        (
            (
                DateTime(2024, 3, 31, 0, 30, 0),
                Duration(nanoseconds=1),
                DateTime(2024, 3, 31, 0, 30, 0, 1),
            ),
            (
                DateTime(2024, 3, 31, 0, 30, 0),
                Duration(hours=24),
                DateTime(2024, 4, 1, 0, 30, 0),
            ),
            (
                DateTime(2025, 1, 1, 13, 45, 30, 123456789),
                Duration(seconds=-50400),
                DateTime(2024, 12, 31, 23, 45, 30, 123456789),
            ),
            (
                DateTime(2024, 3, 31, 0, 30, 0),
                timedelta(microseconds=1),
                DateTime(2024, 3, 31, 0, 30, 0, 1000),
            ),
            (
                DateTime(2024, 3, 31, 0, 30, 0),
                timedelta(hours=24),
                DateTime(2024, 4, 1, 0, 30, 0),
            ),
            (
                DateTime(2025, 1, 1, 13, 45, 30, 123456789),
                timedelta(seconds=-50400),
                DateTime(2024, 12, 31, 23, 45, 30, 123456789),
            ),
        ),
    )
    @pytest.mark.parametrize(
        "tz",
        (None, timezone_utc, timezone_utc_p2h, timezone_berlin),
    )
    def test_add_duration(
        self,
        dt_early: DateTime | datetime,
        delta: Duration | timedelta,
        dt_late: DateTime | datetime,
        tz: BaseTzInfo | None,
    ) -> None:
        if tz is not None:
            dt_early = timezone_utc.localize(dt_early).astimezone(tz)
            dt_late = timezone_utc.localize(dt_late).astimezone(tz)
        assert dt_early + delta == dt_late

    @pytest.mark.parametrize(
        ("dt", "delta"),
        (
            (
                DateTime(9999, 12, 31, 23, 59, 59, 999999999),
                Duration(nanoseconds=1),
            ),
            (
                DateTime(1, 1, 1, 0, 0, 0, 0),
                Duration(nanoseconds=-1),
            ),
            (
                DateTime(9999, 12, 31, 23, 59, 59, 999999999),
                timedelta(microseconds=1),
            ),
            (
                DateTime(1, 1, 1, 0, 0, 0, 0),
                timedelta(microseconds=-1),
            ),
        ),
    )
    def test_add_duration_overflow(
        self,
        dt: DateTime,
        delta: Duration | timedelta,
    ) -> None:
        with pytest.raises(ValueError, match=r"\bout of range\b"):
            _ = dt + delta

    @pytest.mark.parametrize(
        ("datetime_cls", "delta_cls"),
        (
            (datetime, timedelta),  # baseline (what Python's datetime does)
            (DateTime, Duration),
            (DateTime, timedelta),
        ),
    )
    def test_transition_to_summertime(
        self,
        datetime_cls: type[DateTime] | type[datetime],
        delta_cls: type[Duration] | type[timedelta],
    ) -> None:
        dt = datetime_cls(2022, 3, 27, 1, 30)
        dt = timezone_berlin.localize(dt)
        assert dt.utcoffset() == timedelta(hours=1)
        assert isinstance(dt, datetime_cls)
        time = dt.time()
        assert (time.hour, time.minute) == (1, 30)

        dt += delta_cls(hours=1)

        # The native datetime object treats timedelta addition as wall time
        # addition. This is imo silly, but what Python decided to do. So want
        # our implementation to match that. See also:
        # https://stackoverflow.com/questions/76583100/is-pytz-deprecated-now-or-in-the-future-in-python
        assert dt.utcoffset() == timedelta(hours=1)
        assert isinstance(dt, datetime_cls)
        time = dt.time()
        assert (time.hour, time.minute) == (2, 30)

    @pytest.mark.parametrize(
        ("datetime_cls", "delta_cls"),
        (
            (datetime, timedelta),  # baseline (what Python's datetime does)
            (DateTime, Duration),
            (DateTime, timedelta),
        ),
    )
    def test_transition_from_summertime(
        self,
        datetime_cls: type[DateTime] | type[datetime],
        delta_cls: type[Duration] | type[timedelta],
    ) -> None:
        dt = datetime_cls(2022, 10, 30, 2, 30)
        dt = timezone_berlin.localize(dt, is_dst=True)
        assert dt.utcoffset() == timedelta(hours=2)
        assert isinstance(dt, datetime_cls)
        time = dt.time()
        assert (time.hour, time.minute) == (2, 30)

        dt += delta_cls(hours=1)

        # The native datetime object treats timedelta addition as wall time
        # addition. This is imo silly, but what Python decided to do. So want
        # our implementation to match that. See also:
        # https://stackoverflow.com/questions/76583100/is-pytz-deprecated-now-or-in-the-future-in-python
        assert dt.utcoffset() == timedelta(hours=2)
        assert isinstance(dt, datetime_cls)
        time = dt.time()
        assert (time.hour, time.minute) == (3, 30)

    @pytest.mark.parametrize(
        ("dt1", "dt2"),
        (
            (
                DateTime(2018, 4, 27, 23, 0, 17, 914390409),
                DateTime(2018, 4, 27, 23, 0, 17, 914390409),
            ),
            (
                utc.localize(DateTime(2018, 4, 27, 23, 0, 17, 914390409)),
                utc.localize(DateTime(2018, 4, 27, 23, 0, 17, 914390409)),
            ),
            (
                utc.localize(DateTime(2018, 4, 27, 23, 0, 17, 914390409)),
                utc.localize(
                    DateTime(2018, 4, 27, 23, 0, 17, 914390409)
                ).astimezone(timezone_berlin),
            ),
        ),
    )
    @pytest.mark.parametrize("native", (True, False))
    def test_eq(
        self,
        dt1: DateTime | datetime,
        dt2: DateTime | datetime,
        native: bool,
    ) -> None:
        assert isinstance(dt1, DateTime)
        assert isinstance(dt2, DateTime)
        if native:
            dt1 = dt1.replace(nanosecond=dt1.nanosecond // 1000 * 1000)
            dt2 = dt2.to_native()
        assert dt1 == dt2
        assert dt2 == dt1
        # explicitly test that `not !=` is `==` (different code paths)
        assert not dt1 != dt2  # noqa
        assert not dt2 != dt1  # noqa

    @pytest.mark.parametrize(
        ("dt1", "dt2", "native"),
        (
            # nanosecond difference
            (
                DateTime(2018, 4, 27, 23, 0, 17, 914390408),
                DateTime(2018, 4, 27, 23, 0, 17, 914390409),
                False,
            ),
            *(
                (
                    dt1,
                    DateTime(2018, 4, 27, 23, 0, 17, 914390409),
                    native,
                )
                for dt1 in (
                    DateTime(2018, 4, 27, 23, 0, 17, 914391409),
                    DateTime(2018, 4, 27, 23, 0, 18, 914390409),
                    DateTime(2018, 4, 27, 23, 1, 17, 914390409),
                    DateTime(2018, 4, 27, 22, 0, 17, 914390409),
                    DateTime(2018, 4, 26, 23, 0, 17, 914390409),
                    DateTime(2018, 5, 27, 23, 0, 17, 914390409),
                    DateTime(2019, 4, 27, 23, 0, 17, 914390409),
                )
                for native in (True, False)
            ),
            *(
                (
                    # type ignore:
                    # https://github.com/python/typeshed/issues/12715
                    tz1.localize(dt1, is_dst=None),  # type: ignore[arg-type]
                    tz2.localize(
                        DateTime(2018, 4, 27, 23, 0, 17, 914390409),
                        is_dst=None,  # type: ignore[arg-type]
                    ),
                    native,
                )
                for dt1 in (
                    DateTime(2018, 4, 27, 23, 0, 17, 914391409),
                    DateTime(2018, 4, 27, 23, 0, 18, 914390409),
                    DateTime(2018, 4, 27, 23, 1, 17, 914390409),
                    DateTime(2018, 4, 27, 22, 0, 17, 914390409),
                    DateTime(2018, 4, 26, 23, 0, 17, 914390409),
                    DateTime(2018, 5, 27, 23, 0, 17, 914390409),
                    DateTime(2019, 4, 27, 23, 0, 17, 914390409),
                )
                for native in (True, False)
                for tz1, tz2 in itertools.combinations_with_replacement(
                    (timezone_utc, timezone_utc_p2h, timezone_berlin), 2
                )
            ),
        ),
    )
    def test_ne(
        self,
        dt1: DateTime | datetime,
        dt2: DateTime | datetime,
        native: bool,
    ) -> None:
        assert isinstance(dt1, DateTime)
        assert isinstance(dt2, DateTime)
        if native:
            dt2 = dt2.to_native()
        assert dt1 != dt2
        assert dt2 != dt1
        # explicitly test that `not ==` is `!=` (different code paths)
        assert not dt1 == dt2  # noqa
        assert not dt2 == dt1  # noqa

    @pytest.mark.parametrize(
        "other",
        (
            object(),
            1,
            DateTime(2018, 4, 27, 23, 0, 17, 914391409)._to_clock_time(),
            (
                DateTime(2018, 4, 27, 23, 0, 17, 914391409)
                - DateTime(1970, 1, 1)
            ),
        ),
    )
    def test_ne_object(self, other: object) -> None:
        dt = DateTime(2018, 4, 27, 23, 0, 17, 914391409)
        assert dt != other
        assert other != dt
        # explicitly test that `not ==` is `!=` (different code paths)
        assert not dt == other  # noqa
        assert not other == dt  # noqa

    def test_normalization(self) -> None:
        ndt1 = timezone_us_eastern.normalize(
            DateTime(2018, 4, 27, 23, 0, 17, tzinfo=timezone_us_eastern)
        )
        ndt2 = timezone_us_eastern.normalize(
            datetime(2018, 4, 27, 23, 0, 17, tzinfo=timezone_us_eastern)
        )
        assert ndt1 == ndt2

    def test_localization(self) -> None:
        ldt1 = timezone_us_eastern.localize(datetime(2018, 4, 27, 23, 0, 17))
        ldt2 = timezone_us_eastern.localize(DateTime(2018, 4, 27, 23, 0, 17))
        assert ldt1 == ldt2

    def test_from_native(self) -> None:
        native = datetime(2018, 10, 1, 12, 34, 56, 789123)
        dt = DateTime.from_native(native)
        assert dt.year == native.year
        assert dt.month == native.month
        assert dt.day == native.day
        assert dt.hour == native.hour
        assert dt.minute == native.minute
        assert dt.second == native.second
        assert dt.nanosecond == native.microsecond * 1000

    def test_to_native(self) -> None:
        dt = DateTime(2018, 10, 1, 12, 34, 56, 789123456)
        native = dt.to_native()
        assert dt.year == native.year
        assert dt.month == native.month
        assert dt.day == native.day
        assert dt.hour == native.hour
        assert dt.minute == native.minute
        assert dt.second == native.second
        assert dt.nanosecond // 1000 == native.microsecond

    @pytest.mark.parametrize(
        ("dt", "expected"),
        (
            (
                DateTime(2018, 10, 1, 12, 34, 56, 789123456),
                "2018-10-01T12:34:56.789123456",
            ),
            (
                datetime(2018, 10, 1, 12, 34, 56, 789123),
                "2018-10-01T12:34:56.789123",
            ),
            (
                DateTime(2018, 10, 1, 12, 34, 56, 789000000),
                "2018-10-01T12:34:56.789000000",
            ),
            (
                datetime(2018, 10, 1, 12, 34, 56, 789000),
                "2018-10-01T12:34:56.789000",
            ),
            (
                DateTime(1, 1, 1, 0, 0, 0, 0),
                "0001-01-01T00:00:00",
            ),
            (
                datetime(1, 1, 1, 0, 0, 0, 0),
                "0001-01-01T00:00:00",
            ),
            (
                DateTime(9999, 12, 31, 23, 59, 59, 999999999),
                "9999-12-31T23:59:59.999999999",
            ),
            (
                datetime(9999, 12, 31, 23, 59, 59, 999999),
                "9999-12-31T23:59:59.999999",
            ),
            (
                timezone_us_eastern.localize(
                    DateTime(2018, 10, 1, 12, 34, 56, 789123456)
                ),
                "2018-10-01T12:34:56.789123456-04:00",
            ),
            (
                timezone_us_eastern.localize(
                    datetime(2018, 10, 1, 12, 34, 56, 789123)
                ),
                "2018-10-01T12:34:56.789123-04:00",
            ),
            (
                timezone_us_eastern.localize(
                    DateTime(2018, 10, 1, 12, 34, 56, 789000000)
                ),
                "2018-10-01T12:34:56.789000000-04:00",
            ),
            (
                timezone_us_eastern.localize(
                    datetime(2018, 10, 1, 12, 34, 56, 789000)
                ),
                "2018-10-01T12:34:56.789000-04:00",
            ),
            (
                utc.localize(DateTime(2018, 10, 1, 12, 34, 56, 789123456)),
                "2018-10-01T12:34:56.789123456+00:00",
            ),
            (
                utc.localize(datetime(2018, 10, 1, 12, 34, 56, 789123)),
                "2018-10-01T12:34:56.789123+00:00",
            ),
        ),
    )
    def test_iso_format(self, dt, expected) -> None:
        assert dt.isoformat() == expected

    def test_from_iso_format_hour_only(self) -> None:
        expected = DateTime(2018, 10, 1, 12, 0, 0)
        actual = DateTime.from_iso_format("2018-10-01T12")
        assert expected == actual

    def test_from_iso_format_hour_and_minute(self) -> None:
        expected = DateTime(2018, 10, 1, 12, 34, 0)
        actual = DateTime.from_iso_format("2018-10-01T12:34")
        assert expected == actual

    def test_from_iso_format_hour_minute_second(self) -> None:
        expected = DateTime(2018, 10, 1, 12, 34, 56)
        actual = DateTime.from_iso_format("2018-10-01T12:34:56")
        assert expected == actual

    def test_from_iso_format_hour_minute_second_milliseconds(self) -> None:
        expected = DateTime(2018, 10, 1, 12, 34, 56, 123000000)
        actual = DateTime.from_iso_format("2018-10-01T12:34:56.123")
        assert expected == actual

    def test_from_iso_format_hour_minute_second_microseconds(self) -> None:
        expected = DateTime(2018, 10, 1, 12, 34, 56, 123456000)
        actual = DateTime.from_iso_format("2018-10-01T12:34:56.123456")
        assert expected == actual

    def test_from_iso_format_hour_minute_second_nanosecond(self) -> None:
        expected = DateTime(2018, 10, 1, 12, 34, 56, 123456789)
        actual = DateTime.from_iso_format("2018-10-01T12:34:56.123456789")
        assert expected == actual

    def test_from_iso_format_with_positive_tz(self) -> None:
        tz = FixedOffset(754)
        expected = DateTime(2018, 10, 1, 12, 34, 56, 123456789, tzinfo=tz)
        actual = DateTime.from_iso_format(
            "2018-10-01T12:34:56.123456789+12:34"
        )
        assert expected == actual

    def test_from_iso_format_with_negative_tz(self) -> None:
        tz = FixedOffset(-754)
        expected = DateTime(2018, 10, 1, 12, 34, 56, 123456789, tzinfo=tz)
        actual = DateTime.from_iso_format(
            "2018-10-01T12:34:56.123456789-12:34"
        )
        assert expected == actual

    def test_from_iso_format_with_positive_long_tz(self) -> None:
        tz = FixedOffset(754)
        expected = DateTime(2018, 10, 1, 12, 34, 56, 123456789, tzinfo=tz)
        actual = DateTime.from_iso_format(
            "2018-10-01T12:34:56.123456789+12:34:56.123456"
        )
        assert expected == actual

    def test_from_iso_format_with_negative_long_tz(self) -> None:
        tz = FixedOffset(-754)
        expected = DateTime(2018, 10, 1, 12, 34, 56, 123456789, tzinfo=tz)
        actual = DateTime.from_iso_format(
            "2018-10-01T12:34:56.123456789-12:34:56.123456"
        )
        assert expected == actual

    @pytest.mark.parametrize("dt", make_reduce_datetimes())
    def test_copy(self, dt):
        dt.foo = [1, 2]
        dt2 = copy.copy(dt)
        assert dt == dt2
        assert dt is not dt2
        assert dt.foo is dt2.foo

    @pytest.mark.parametrize("dt", make_reduce_datetimes())
    def test_deep_copy(self, dt):
        dt.foo = [1, [2]]
        dt2 = copy.deepcopy(dt)
        assert dt == dt2
        assert dt is not dt2
        assert dt.foo == dt2.foo
        assert dt.foo is not dt2.foo
        assert dt.foo[1] is not dt2.foo[1]

    @pytest.mark.parametrize("expected", make_reduce_datetimes())
    def test_pickle(self, expected):
        expected.foo = [1, [2]]
        actual = pickle.loads(pickle.dumps(expected))
        assert expected == actual
        assert expected is not actual
        assert expected.foo == actual.foo
        assert expected.foo is not actual.foo


def test_iso_format_with_time_zone_case_1() -> None:
    expected = DateTime(2019, 10, 30, 7, 54, 2, 129790999, tzinfo=timezone_utc)
    assert expected.iso_format() == "2019-10-30T07:54:02.129790999+00:00"
    assert expected.tzinfo == FixedOffset(0)
    actual = DateTime.from_iso_format("2019-10-30T07:54:02.129790999+00:00")
    assert expected == actual


def test_iso_format_with_time_zone_case_2() -> None:
    expected = DateTime.from_iso_format("2019-10-30T07:54:02.129790999+01:00")
    assert expected.tzinfo == FixedOffset(60)
    assert expected.iso_format() == "2019-10-30T07:54:02.129790999+01:00"


def test_to_native_case_1() -> None:
    dt = DateTime.from_iso_format("2019-10-30T12:34:56.789123456")
    native = dt.to_native()
    assert native.hour == dt.hour
    assert native.minute == dt.minute
    assert (
        nano_add(native.second, nano_div(native.microsecond, 1000000))
        == 56.789123
    )
    assert native.tzinfo is None
    assert native.isoformat() == "2019-10-30T12:34:56.789123"


def test_to_native_case_2() -> None:
    dt = DateTime.from_iso_format("2019-10-30T12:34:56.789123456+00:00")
    native = dt.to_native()
    assert native.hour == dt.hour
    assert native.minute == dt.minute
    assert (
        nano_add(native.second, nano_div(native.microsecond, 1000000))
        == 56.789123
    )
    assert native.tzinfo == FixedOffset(0)
    assert native.isoformat() == "2019-10-30T12:34:56.789123+00:00"


def test_to_native_case_3() -> None:
    timestamp = "2021-04-06T00:00:00.500006+00:00"
    neo4j_datetime = DateTime.from_iso_format(timestamp)
    native_from_neo4j = neo4j_datetime.to_native()
    native_from_datetime = datetime(
        2021, 4, 6, 0, 0, 0, 500006, tzinfo=timezone_utc
    )

    assert neo4j_datetime == native_from_datetime
    assert native_from_neo4j == native_from_datetime


def test_from_native_case_1() -> None:
    native = datetime(2018, 10, 1, 12, 34, 56, 789123)
    dt = DateTime.from_native(native)
    assert dt.year == native.year
    assert dt.month == native.month
    assert dt.day == native.day
    assert dt.hour == native.hour
    assert dt.minute == native.minute
    assert dt.second == native.second
    assert dt.nanosecond == native.microsecond * 1000
    assert dt.tzinfo is None


def test_from_native_case_2() -> None:
    native = datetime(2018, 10, 1, 12, 34, 56, 789123, FixedOffset(0))
    dt = DateTime.from_native(native)
    assert dt.year == native.year
    assert dt.month == native.month
    assert dt.day == native.day
    assert dt.hour == native.hour
    assert dt.minute == native.minute
    assert dt.second == native.second
    assert dt.nanosecond == native.microsecond * 1000
    assert dt.tzinfo == FixedOffset(0)


@pytest.mark.parametrize(
    ("native", "expected"),
    (
        (
            datetime(2018, 10, 1, 12, 34, 56, 789123),
            DateTime(2018, 10, 1, 12, 34, 56, 789123000),
        ),
        (
            datetime(2018, 10, 1, 12, 34, 56, 789123, FixedOffset(0)),
            DateTime(2018, 10, 1, 12, 34, 56, 789123000, FixedOffset(0)),
        ),
        (
            datetime(2018, 10, 1, 12, 34, 56, 789123, FixedOffset(1439)),
            DateTime(2018, 10, 1, 12, 34, 56, 789123000, FixedOffset(1439)),
        ),
        (
            datetime(2018, 10, 1, 12, 34, 56, 789123, FixedOffset(-1439)),
            DateTime(2018, 10, 1, 12, 34, 56, 789123000, FixedOffset(-1439)),
        ),
        (
            datetime(2018, 10, 1, 12, 34, 56, 789123, datetime_timezone_p2h),
            make_datetime(
                2018, 10, 1, 12, 34, 56, 789123000, datetime_timezone_p2h
            ),
        ),
        (
            datetime(2026, 10, 25, 2, 30, 0, 0, zoneinfo_berlin, fold=0),
            make_datetime(2026, 10, 25, 2, 30, 0, 0, zoneinfo_berlin),
        ),
        (
            datetime(2026, 10, 25, 2, 30, 0, 0, zoneinfo_berlin, fold=1),
            make_datetime(2026, 10, 25, 2, 30, 0, 0, zoneinfo_berlin),
        ),
        (
            datetime(2018, 10, 1, 12, 34, 56, 789123, datetime_timezone_p1s),
            make_datetime(
                2018, 10, 1, 12, 34, 56, 789123000, datetime_timezone_p1s
            ),
        ),
    ),
)
def test_from_native(native: datetime, expected: DateTime) -> None:
    import warnings

    warnings.simplefilter("ignore")
    with maybe_unsupported_tzinfo_warning(native.tzinfo):
        dt = DateTime.from_native(native)
    assert dt.year == expected.year
    assert dt.month == expected.month
    assert dt.day == expected.day
    assert dt.hour == expected.hour
    assert dt.minute == expected.minute
    assert dt.second == expected.second
    assert dt.nanosecond == expected.nanosecond
    assert dt.tzinfo == expected.tzinfo


@pytest.mark.parametrize("tzinfo", (datetime_timezone_p2h, zoneinfo_berlin))
def test_warns_of_unsupported_tzinfo_impl(tzinfo: datetime_tzinfo) -> None:
    with unsupported_tzinfo_warning(tzinfo):
        DateTime(2024, 1, 1, 0, 0, 0, tzinfo=tzinfo)


@pytest.mark.parametrize("datetime_cls", (DateTime, datetime))
@pytest.mark.parametrize(
    "utc_impl",
    (utc, datetime_timezone(timedelta(0))),
)
def test_transition_to_summertime_in_utc_space(datetime_cls, utc_impl) -> None:
    if datetime_cls == DateTime:
        dt = datetime_cls(2022, 3, 27, 1, 30, 1, 123456789)
    else:
        dt = datetime_cls(2022, 3, 27, 1, 30, 1, 123456)
    dt = timezone_berlin.localize(dt)
    assert isinstance(dt, datetime_cls)
    assert dt.utcoffset() == timedelta(hours=1)
    time = dt.time()
    assert (time.hour, time.minute, time.second) == (1, 30, 1)
    if datetime_cls == DateTime:
        assert time.nanosecond == 123456789
    else:
        assert time.microsecond == 123456

    with maybe_unsupported_tzinfo_warning(utc_impl, typ=datetime_cls):
        dt = dt.astimezone(utc_impl)
    assert isinstance(dt, datetime_cls)
    assert dt.utcoffset() == timedelta(0)
    time = dt.time()
    assert (time.hour, time.minute) == (0, 30)

    with maybe_unsupported_tzinfo_warning(utc_impl, typ=datetime_cls):
        dt += timedelta(hours=1)
    assert isinstance(dt, datetime_cls)
    assert dt.utcoffset() == timedelta(0)
    time = dt.time()
    assert (time.hour, time.minute) == (1, 30)

    dt = dt.astimezone(timezone_berlin)
    assert isinstance(dt, datetime_cls)
    assert dt.utcoffset() == timedelta(hours=2)
    time = dt.time()
    assert (time.hour, time.minute) == (3, 30)
    if datetime_cls == DateTime:
        assert time.nanosecond == 123456789
    else:
        assert time.microsecond == 123456


@pytest.mark.parametrize(
    ("dt1", "dt2"),
    (
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123),
            DateTime(2022, 11, 25, 12, 34, 56, 789123000),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123456),
            DateTime(2022, 11, 25, 12, 34, 56, 789123456),
        ),
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123, FixedOffset(1)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123000, FixedOffset(1)),
        ),
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123, FixedOffset(-1)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123000, FixedOffset(-1)),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(1)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(1)),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(-1)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(-1)),
        ),
        (
            DateTime(2022, 11, 25, 12, 35, 56, 789123456, FixedOffset(1)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(0)),
        ),
        (
            # Not testing our library directly, but asserting that Python's
            # datetime implementation is aligned with ours.
            datetime(2022, 11, 25, 12, 35, 56, 789123, FixedOffset(1)),
            datetime(2022, 11, 25, 12, 34, 56, 789123, FixedOffset(0)),
        ),
        (
            datetime(2022, 11, 25, 12, 35, 56, 789123, FixedOffset(1)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123000, FixedOffset(0)),
        ),
        (
            DateTime(2022, 11, 25, 12, 35, 56, 789123123, FixedOffset(1)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123123, FixedOffset(0)),
        ),
        (
            timezone_london.localize(
                datetime(2022, 11, 25, 12, 34, 56, 789123)
            ),
            timezone_berlin.localize(
                datetime(2022, 11, 25, 13, 34, 56, 789123)
            ),
        ),
        (
            timezone_london.localize(
                datetime(2022, 11, 25, 12, 34, 56, 789123)
            ),
            timezone_berlin.localize(
                DateTime(2022, 11, 25, 13, 34, 56, 789123000)
            ),
        ),
        (
            timezone_london.localize(
                DateTime(2022, 1, 25, 12, 34, 56, 789123123)
            ),
            timezone_berlin.localize(
                DateTime(2022, 1, 25, 13, 34, 56, 789123123)
            ),
        ),
    ),
)
def test_equality(dt1, dt2) -> None:
    assert dt1 == dt2
    assert dt2 == dt1
    assert dt1 <= dt2
    assert dt2 <= dt1
    assert dt1 >= dt2
    assert dt2 >= dt1


@pytest.mark.parametrize(
    ("dt1", "dt2"),
    (
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123),
            DateTime(2022, 11, 25, 12, 34, 56, 789123001),
        ),
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123),
            DateTime(2022, 11, 25, 12, 34, 56, 789124000),
        ),
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123),
            DateTime(2022, 11, 25, 12, 34, 57, 789123000),
        ),
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123),
            DateTime(2022, 11, 25, 12, 35, 56, 789123000),
        ),
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123),
            DateTime(2022, 11, 25, 13, 34, 56, 789123000),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123456),
            DateTime(2022, 11, 25, 12, 34, 56, 789123450),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123456),
            DateTime(2022, 11, 25, 12, 34, 57, 789123456),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123456),
            DateTime(2022, 11, 25, 12, 35, 56, 789123456),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123456),
            DateTime(2022, 11, 25, 13, 34, 56, 789123456),
        ),
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123, FixedOffset(2)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123000, FixedOffset(1)),
        ),
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123, FixedOffset(-2)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123000, FixedOffset(-1)),
        ),
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123),
            DateTime(2022, 11, 25, 12, 34, 56, 789123000, FixedOffset(0)),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(2)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(1)),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(-2)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(-1)),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123456),
            DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(0)),
        ),
        (
            DateTime(2022, 11, 25, 13, 34, 56, 789123456, FixedOffset(1)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(0)),
        ),
        (
            DateTime(2022, 11, 25, 11, 34, 56, 789123456, FixedOffset(1)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(0)),
        ),
    ),
)
def test_inequality(dt1, dt2) -> None:
    assert dt1 != dt2
    assert dt2 != dt1
    assert dt1 != dt2
    assert dt2 != dt1


@pytest.mark.parametrize(
    ("dt1", "dt2"),
    tuple(
        itertools.product(
            (
                datetime(2022, 11, 25, 12, 34, 56, 789123),
                DateTime(2022, 11, 25, 12, 34, 56, 789123000),
                datetime(2022, 11, 25, 12, 34, 56, 789123, FixedOffset(0)),
                DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(0)),
                datetime(2022, 11, 25, 12, 35, 56, 789123, FixedOffset(1)),
                DateTime(2022, 11, 25, 12, 35, 56, 789123456, FixedOffset(1)),
                datetime(2022, 11, 25, 12, 34, 56, 789123, FixedOffset(-1)),
                DateTime(2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(-1)),
                datetime(
                    2022, 11, 25, 12, 34, 56, 789123, FixedOffset(60 * -16)
                ),
                DateTime(
                    2022, 11, 25, 12, 34, 56, 789123000, FixedOffset(60 * -16)
                ),
                datetime(
                    2022, 11, 25, 11, 34, 56, 789123, FixedOffset(60 * -17)
                ),
                DateTime(
                    2022, 11, 25, 11, 34, 56, 789123000, FixedOffset(60 * -17)
                ),
                DateTime(
                    2022, 11, 25, 12, 34, 56, 789123456, FixedOffset(60 * -16)
                ),
                DateTime(
                    2022, 11, 25, 11, 34, 56, 789123456, FixedOffset(60 * -17)
                ),
            ),
            repeat=2,
        )
    ),
)
def test_hashed_equality(dt1, dt2) -> None:
    if dt1 == dt2:
        s = {dt1}
        assert dt1 in s
        assert dt2 in s
        s = {dt2}
        assert dt1 in s
        assert dt2 in s
    else:
        s = {dt1}
        assert dt1 in s
        assert dt2 not in s
        s = {dt2}
        assert dt1 not in s
        assert dt2 in s


@pytest.mark.parametrize(
    ("dt1", "dt2"),
    tuple(
        itertools.product(
            (
                datetime(2022, 11, 25, 12, 34, 56, 789123),
                DateTime(2022, 11, 25, 12, 34, 56, 789123000),
                DateTime(2022, 11, 25, 12, 34, 56, 789123001),
            ),
            repeat=2,
        )
    ),
)
@pytest.mark.parametrize(
    "tz",
    (FixedOffset(0), FixedOffset(1), FixedOffset(-1), utc),
)
@pytest.mark.parametrize(
    "op",
    (operator.lt, operator.le, operator.gt, operator.ge),
)
def test_comparison_with_only_one_naive_fails(dt1, dt2, tz, op) -> None:
    dt1 = dt1.replace(tzinfo=tz)
    with pytest.raises(TypeError, match="naive"):
        op(dt1, dt2)


@pytest.mark.parametrize(
    ("dt1", "dt2"),
    tuple(
        itertools.product(
            (
                datetime(2022, 11, 25, 12, 34, 56, 789123),
                DateTime(2022, 11, 25, 12, 34, 56, 789123000),
                DateTime(2022, 11, 25, 12, 34, 56, 789123001),
            ),
            repeat=2,
        )
    ),
)
@pytest.mark.parametrize(
    "tz",
    (
        timezone("Europe/Paris"),
        timezone("Europe/Berlin"),
    ),
)
@pytest.mark.parametrize(
    "op",
    (
        operator.lt,
        operator.le,
        operator.gt,
        operator.ge,
    ),
)
def test_comparison_with_one_naive_and_not_fixed_tz(dt1, dt2, tz, op) -> None:
    dt1tz = tz.localize(dt1)
    with pytest.raises(TypeError, match="naive"):
        op(dt1tz, dt2)


@pytest.mark.parametrize(
    ("dt1", "dt2"),
    (
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123),
            datetime(2022, 11, 25, 12, 34, 56, 789124),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123000),
            datetime(2022, 11, 25, 12, 34, 56, 789124),
        ),
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123),
            DateTime(2022, 11, 25, 12, 34, 56, 789124000),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123000),
            DateTime(2022, 11, 25, 12, 34, 56, 789124000),
        ),
        (
            datetime(2022, 11, 24, 12, 34, 56, 789123),
            datetime(2022, 11, 25, 12, 34, 56, 789123),
        ),
        (
            datetime(2022, 11, 24, 12, 34, 56, 789123),
            DateTime(2022, 11, 25, 12, 34, 56, 789123000),
        ),
        (
            DateTime(2022, 11, 24, 12, 34, 56, 789123123),
            DateTime(2022, 11, 25, 12, 34, 56, 789123123),
        ),
        (
            datetime(2022, 11, 24, 12, 34, 57, 789123),
            datetime(2022, 11, 25, 12, 34, 56, 789123),
        ),
        (
            datetime(2022, 11, 24, 12, 34, 57, 789123),
            DateTime(2022, 11, 25, 12, 34, 56, 789123000),
        ),
        (
            DateTime(2022, 11, 24, 12, 34, 57, 789123123),
            DateTime(2022, 11, 25, 12, 34, 56, 789123123),
        ),
        (
            datetime(2022, 11, 25, 12, 34, 56, 789123, FixedOffset(1)),
            datetime(2022, 11, 25, 12, 34, 56, 789124, FixedOffset(1)),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123000, FixedOffset(1)),
            datetime(2022, 11, 25, 12, 34, 56, 789124, FixedOffset(1)),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123000, FixedOffset(1)),
            DateTime(2022, 11, 25, 12, 34, 56, 789124000, FixedOffset(1)),
        ),
        (
            DateTime(2022, 11, 25, 12, 34, 56, 789123000, FixedOffset(1)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123001, FixedOffset(1)),
        ),
        (
            datetime(2022, 11, 25, 12, 36, 56, 789123, FixedOffset(1)),
            datetime(2022, 11, 25, 12, 34, 56, 789124, FixedOffset(-1)),
        ),
        (
            DateTime(2022, 11, 25, 12, 36, 56, 789123000, FixedOffset(1)),
            datetime(2022, 11, 25, 12, 34, 56, 789124, FixedOffset(-1)),
        ),
        (
            DateTime(2022, 11, 25, 12, 36, 56, 789123000, FixedOffset(1)),
            DateTime(2022, 11, 25, 12, 34, 56, 789124000, FixedOffset(-1)),
        ),
        (
            DateTime(2022, 11, 25, 12, 36, 56, 789123000, FixedOffset(1)),
            DateTime(2022, 11, 25, 12, 34, 56, 789123001, FixedOffset(-1)),
        ),
    ),
)
def test_comparison(dt1, dt2) -> None:
    assert dt1 < dt2
    assert not dt2 < dt1
    assert dt1 <= dt2
    assert not dt2 <= dt1
    assert dt2 > dt1
    assert not dt1 > dt2
    assert dt2 >= dt1
    assert not dt1 >= dt2


@pytest.mark.parametrize(
    ("dt1_args", "dt2_args"),
    (
        (
            (2022, 11, 25, 12, 34, 56, 789124),
            (2022, 11, 25, 12, 34, 56, 789124),
        ),
        (
            (2022, 11, 25, 12, 33, 56, 789124),
            (2022, 11, 25, 12, 34, 56, 789124),
        ),
        (
            (2022, 11, 25, 12, 34, 56, 789124),
            (2022, 11, 25, 12, 35, 56, 789124),
        ),
        (
            (2022, 11, 25, 12, 32, 56, 789124),
            (2022, 11, 25, 12, 34, 56, 789124),
        ),
        (
            (2022, 11, 25, 12, 34, 56, 789124),
            (2022, 11, 25, 12, 36, 56, 789124),
        ),
    ),
)
@pytest.mark.parametrize("dt1_cls", (DateTime, datetime))
@pytest.mark.parametrize("dt2_cls", (DateTime, datetime))
@pytest.mark.parametrize(
    "tz",
    (FixedOffset(0), FixedOffset(1), FixedOffset(-1), utc, timezone_berlin),
)
def test_comparison_only_one_with_tzinfo(
    dt1_args, dt1_cls, dt2_args, dt2_cls, tz
) -> None:
    dt1 = dt1_cls(*dt1_args)
    dt2 = dt2_cls(*dt2_args, tzinfo=None)
    err_msg = "can't compare offset-naive and offset-aware"
    dt2 = dt2.replace(tzinfo=tz)
    with pytest.raises(TypeError, match=err_msg):
        assert not dt1 < dt2
    with pytest.raises(TypeError, match=err_msg):
        assert not dt2 < dt1
    with pytest.raises(TypeError, match=err_msg):
        assert not dt1 <= dt2
    with pytest.raises(TypeError, match=err_msg):
        assert not dt2 <= dt1
    with pytest.raises(TypeError, match=err_msg):
        assert not dt1 > dt2
    with pytest.raises(TypeError, match=err_msg):
        assert not dt2 > dt1
    with pytest.raises(TypeError, match=err_msg):
        assert not dt1 <= dt2
    with pytest.raises(TypeError, match=err_msg):
        assert not dt2 <= dt1


def test_str() -> None:
    dt = DateTime(2018, 4, 26, 23, 0, 17, 914390409)
    assert str(dt) == "2018-04-26T23:00:17.914390409"


def test_format() -> None:
    dt = DateTime(2018, 4, 26, 23, 0, 17, 914390409)
    assert f"{dt}" == "2018-04-26T23:00:17.914390409"
    assert f"{dt:%Y-%m-%d %H:%M:%S.%f}" == "2018-04-26 23:00:17.914390409"
