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


import datetime
import zoneinfo

import pytest
import pytz

from neo4j._codec.hydration.bolt.v1 import HydrationHandler
from neo4j._codec.packstream import Structure
from neo4j.time import (
    _AVERAGE_SECONDS_IN_DAY,
    _NANO_SECONDS,
    Date,
    DateTime,
    Duration,
    MAX_INT64,
    MIN_INT64,
    Time,
)

from ......._optional_deps import (
    mark_skip_without_optional_dependency,
    np,
    pd,
)
from ......._time_warnings import (
    maybe_unsupported_tzinfo_warning,
    unsupported_tzinfo_warning,
)
from ..._common import (
    CustomDstTimezone,
    CustomFixedOffsetTimzone,
    unsupported_tzinfo_dehydration_warning,
    variable_offset_tzinfo_dehydration_warning,
)
from .._base import HydrationHandlerTestBase


class TestTimeDehydration(HydrationHandlerTestBase):
    @pytest.fixture
    def hydration_handler(self):
        return HydrationHandler()

    @pytest.fixture
    def transformer(self, hydration_scope):
        def transformer(value):
            transformer_ = hydration_scope.dehydration_hooks.get_transformer(
                value
            )
            assert callable(transformer_)
            return transformer_(value)

        return transformer

    @pytest.fixture
    def assert_transforms(self, transformer):
        def assert_(value, expected):
            struct = transformer(value)
            assert struct == expected

        return assert_

    def test_date(self, assert_transforms):
        date = Date(1991, 8, 24)
        assert_transforms(date, Structure(b"D", 7905))

    def test_native_date(self, assert_transforms):
        date = datetime.date(1991, 8, 24)
        assert_transforms(date, Structure(b"D", 7905))

    def test_time(self, assert_transforms):
        time = Time(1, 2, 3, 4, pytz.FixedOffset(60))
        assert_transforms(time, Structure(b"T", 3723000000004, 3600))

    @pytest.mark.parametrize("tz", (pytz.timezone("Europe/Stockholm"),))
    def test_time_dst_offset_pytz(self, tz, assert_transforms):
        # TODO: 7.0 - this behavior is for backward compatibility.
        #             The driver should raise an error in stead.
        time = Time(1, 2, 3, 4, tz)
        offset = tz.utcoffset(time)
        assert offset is not None
        offset_s = offset.days * 86400 + offset.seconds

        with variable_offset_tzinfo_dehydration_warning(tz):
            assert_transforms(time, Structure(b"T", 3723000000004, offset_s))

    @pytest.mark.parametrize(
        "tz",
        (
            zoneinfo.ZoneInfo("Europe/Stockholm"),
            CustomDstTimezone("Europe/Stockholm"),
        ),
    )
    def test_time_dst_offset(self, tz, transformer):
        with maybe_unsupported_tzinfo_warning(tz):
            time = Time(1, 2, 3, 4, tz)
        with pytest.raises(ValueError, match=r"\bnon-fixed UTC offset\b"):
            transformer(time)

    def test_time_native_offset(self, assert_transforms):
        tz = datetime.timezone(datetime.timedelta(minutes=60))
        with unsupported_tzinfo_warning(tz):
            time = Time(1, 2, 3, 4, tz)
        assert_transforms(time, Structure(b"T", 3723000000004, 3600))

    def test_time_custom_offset(self, assert_transforms):
        tz = CustomFixedOffsetTimzone(60)
        with unsupported_tzinfo_warning(tz):
            time = Time(1, 2, 3, 4, tz)
        assert_transforms(time, Structure(b"T", 3723000000004, 3600))

    def test_native_time(self, assert_transforms):
        time = datetime.time(1, 2, 3, 4, pytz.FixedOffset(60))
        assert_transforms(time, Structure(b"T", 3723000004000, 3600))

    def test_native_time_native_offset(self, assert_transforms):
        tz = datetime.timezone(datetime.timedelta(minutes=60))
        time = datetime.time(1, 2, 3, 4, tz)
        assert_transforms(time, Structure(b"T", 3723000004000, 3600))

    def test_native_time_custom_offset(self, assert_transforms):
        tz = CustomFixedOffsetTimzone(60)
        time = datetime.time(1, 2, 3, 4, tz)
        assert_transforms(time, Structure(b"T", 3723000004000, 3600))

    def test_time_negative_offset(self, assert_transforms):
        time = Time(1, 2, 3, 4, pytz.FixedOffset(-60))
        assert_transforms(time, Structure(b"T", 3723000000004, -3600))

    def test_time_native_negative_offset(self, assert_transforms):
        tz = datetime.timezone(datetime.timedelta(minutes=-60))
        with unsupported_tzinfo_warning(tz):
            time = Time(1, 2, 3, 4, tz)
        assert_transforms(time, Structure(b"T", 3723000000004, -3600))

    def test_native_time_negative_offset(self, assert_transforms):
        time = datetime.time(1, 2, 3, 4, pytz.FixedOffset(-60))
        assert_transforms(time, Structure(b"T", 3723000004000, -3600))

    def test_native_time_native_negative_offset(self, assert_transforms):
        tz = datetime.timezone(datetime.timedelta(minutes=-60))
        time = datetime.time(1, 2, 3, 4, tz)
        assert_transforms(time, Structure(b"T", 3723000004000, -3600))

    def test_local_time(self, assert_transforms):
        time = Time(1, 2, 3, 4)
        assert_transforms(time, Structure(b"t", 3723000000004))

    def test_local_native_time(self, assert_transforms):
        time = datetime.time(1, 2, 3, 4)
        assert_transforms(time, Structure(b"t", 3723000004000))

    def test_local_date_time(self, assert_transforms):
        dt = DateTime(2018, 10, 12, 11, 37, 41, 474716862)
        assert_transforms(dt, Structure(b"d", 1539344261, 474716862))

    def test_native_local_date_time(self, assert_transforms):
        dt = datetime.datetime(2018, 10, 12, 11, 37, 41, 474716)
        assert_transforms(dt, Structure(b"d", 1539344261, 474716000))

    @mark_skip_without_optional_dependency(np)
    def test_numpy_local_date_time(self, assert_transforms):
        dt = np.datetime64("2018-10-12T11:37:41.474716862")
        assert_transforms(dt, Structure(b"d", 1539344261, 474716862))

    @mark_skip_without_optional_dependency(np)
    def test_numpy_nat_local_date_time(self, assert_transforms):
        dt = np.datetime64("NaT", "ns")
        assert_transforms(dt, None)

    @pytest.mark.parametrize(
        ("value", "error"),
        (
            (np.datetime64(10000 - 1970, "Y"), ValueError),
            (np.datetime64("+10000-01-01"), ValueError),
            (np.datetime64(-1970, "Y"), ValueError),
            (np.datetime64("0000-12-31"), ValueError),
        ),
    )
    @mark_skip_without_optional_dependency(np)
    def test_numpy_invalid_local_date_time(self, value, error, transformer):
        with pytest.raises(error):
            transformer(value)

    @mark_skip_without_optional_dependency(pd)
    @pytest.mark.parametrize(
        ("dt_str", "fields"),
        (
            (
                "2018-10-12T11:37:41.474716862",
                (1539344261, 474716862),
            ),
            (
                "9999-12-31T23:59:59.999",
                (253402300799, 999000000),
            ),
            (
                "0001-01-01T00:00:00",
                (-62135596800, 0),
            ),
        ),
    )
    def test_pandas_local_date_time(self, dt_str, fields, assert_transforms):
        dt = pd.Timestamp(dt_str)
        assert_transforms(dt, Structure(b"d", *fields))

    @mark_skip_without_optional_dependency(pd)
    def test_pandas_nat_local_date_time(self, assert_transforms):
        dt = pd.NaT
        assert_transforms(dt, None)

    def test_date_time_fixed_offset(self, assert_transforms):
        dt = DateTime(
            2018, 10, 12, 11, 37, 41, 474716862, pytz.FixedOffset(60)
        )
        assert_transforms(dt, Structure(b"F", 1539344261, 474716862, 3600))

    def test_native_date_time_fixed_offset(self, assert_transforms):
        dt = datetime.datetime(
            2018, 10, 12, 11, 37, 41, 474716, pytz.FixedOffset(60)
        )
        assert_transforms(dt, Structure(b"F", 1539344261, 474716000, 3600))

    def test_date_time_fixed_native_offset(self, assert_transforms):
        tz = datetime.timezone(datetime.timedelta(minutes=60))
        with unsupported_tzinfo_warning(tz):
            dt = DateTime(2018, 10, 12, 11, 37, 41, 474716862, tz)
            assert_transforms(dt, Structure(b"F", 1539344261, 474716862, 3600))

    def test_native_date_time_fixed_native_offset(self, assert_transforms):
        tz = datetime.timezone(datetime.timedelta(minutes=60))
        dt = datetime.datetime(2018, 10, 12, 11, 37, 41, 474716, tz)
        assert_transforms(dt, Structure(b"F", 1539344261, 474716000, 3600))

    def test_native_date_time_fixed_native_offset_s(self, assert_transforms):
        tz = datetime.timezone(datetime.timedelta(minutes=60, seconds=30))
        dt = datetime.datetime(2018, 10, 12, 11, 37, 41, 474716, tz)
        assert_transforms(dt, Structure(b"F", 1539344261, 474716000, 3630))

    def test_native_date_time_fixed_native_offset_ms(self, transformer):
        tz = datetime.timezone(datetime.timedelta(minutes=60, microseconds=30))
        dt = datetime.datetime(2018, 10, 12, 11, 37, 41, 474716, tz)
        with pytest.raises(ValueError, match=r"\bsub-second\b.*\boffsets?\b"):
            transformer(dt)

    def test_date_time_fixed_custom_offset(self, assert_transforms):
        tz = CustomFixedOffsetTimzone(60)
        with unsupported_tzinfo_warning(tz):
            dt = DateTime(2018, 10, 12, 11, 37, 41, 474716862, tz)
            assert_transforms(dt, Structure(b"F", 1539344261, 474716862, 3600))

    def test_native_date_time_fixed_custom_offset(self, assert_transforms):
        tz = CustomFixedOffsetTimzone(60)
        dt = datetime.datetime(2018, 10, 12, 11, 37, 41, 474716, tz)
        assert_transforms(dt, Structure(b"F", 1539344261, 474716000, 3600))

    @mark_skip_without_optional_dependency(pd)
    def test_pandas_date_time_fixed_offset(self, assert_transforms):
        dt = pd.Timestamp("2018-10-12T11:37:41.474716862+0100")
        assert_transforms(dt, Structure(b"F", 1539344261, 474716862, 3600))

    def test_date_time_fixed_negative_offset(self, assert_transforms):
        tz = pytz.FixedOffset(-60)
        dt = DateTime(2018, 10, 12, 11, 37, 41, 474716862, tz)
        assert_transforms(dt, Structure(b"F", 1539344261, 474716862, -3600))

    def test_native_date_time_fixed_negative_offset(self, assert_transforms):
        tz = pytz.FixedOffset(-60)
        dt = datetime.datetime(2018, 10, 12, 11, 37, 41, 474716, tz)
        assert_transforms(dt, Structure(b"F", 1539344261, 474716000, -3600))

    def test_date_time_fixed_negative_native_offset(self, assert_transforms):
        tz = datetime.timezone(datetime.timedelta(minutes=-60))
        with unsupported_tzinfo_warning(tz):
            dt = DateTime(2018, 10, 12, 11, 37, 41, 474716862, tz)
            assert_transforms(
                dt,
                Structure(b"F", 1539344261, 474716862, -3600),
            )

    def test_native_date_time_fixed_negative_native_offset(
        self, assert_transforms
    ):
        tz = datetime.timezone(datetime.timedelta(minutes=-60))
        dt = datetime.datetime(2018, 10, 12, 11, 37, 41, 474716, tz)
        assert_transforms(dt, Structure(b"F", 1539344261, 474716000, -3600))

    def test_date_time_fixed_negative_custom_offset(self, assert_transforms):
        tz = CustomFixedOffsetTimzone(-60)
        with unsupported_tzinfo_warning(tz):
            dt = DateTime(2018, 10, 12, 11, 37, 41, 474716862, tz)
            assert_transforms(
                dt,
                Structure(b"F", 1539344261, 474716862, -3600),
            )

    def test_native_date_time_fixed_negative_custom_offset(
        self, assert_transforms
    ):
        tz = CustomFixedOffsetTimzone(-60)
        dt = datetime.datetime(2018, 10, 12, 11, 37, 41, 474716, tz)
        assert_transforms(dt, Structure(b"F", 1539344261, 474716000, -3600))

    @mark_skip_without_optional_dependency(pd)
    def test_pandas_date_time_fixed_negative_offset(self, assert_transforms):
        dt = pd.Timestamp("2018-10-12T11:37:41.474716862-0100")
        assert_transforms(dt, Structure(b"F", 1539344261, 474716862, -3600))

    def test_date_time_zone_id(self, assert_transforms):
        tz = pytz.timezone("Europe/Stockholm")
        dt = DateTime(2018, 10, 12, 11, 37, 41, 474716862, tz)
        assert_transforms(
            dt, Structure(b"f", 1539344261, 474716862, "Europe/Stockholm")
        )

    @pytest.mark.parametrize(
        ("dt", "s"),
        (
            pytest.param(
                DateTime(9999, 12, 31, 23, 59, 59, 999999999),
                253402300799,
                id="DateTime.max",
            ),
            pytest.param(
                DateTime(1, 1, 1, 0, 0, 0, 0),
                -62135596800,
                id="DateTime.min",
            ),
            pytest.param(
                datetime.datetime(9999, 12, 31, 23, 59, 59, 999999),
                253402300799,
                id="datetime.max",
            ),
            pytest.param(
                datetime.datetime(1, 1, 1, 0, 0, 0, 0),
                -62135596800,
                id="datetime.min",
            ),
        ),
    )
    @pytest.mark.parametrize(
        ("tz_id", "offset_s"),
        (
            ("Etc/GMT+12", -12 * 3600),
            ("Etc/GMT-12", 12 * 3600),
        ),
    )
    def test_date_time_zone_id_limits(
        self,
        dt: DateTime | datetime.datetime,
        s: int,
        tz_id: str,
        offset_s: int,
        assert_transforms,
    ):
        if isinstance(dt, DateTime):
            ns = dt.nanosecond
        else:
            ns = dt.microsecond * 1000
        tz = pytz.timezone(tz_id)
        dt = dt.replace(tzinfo=tz)
        assert_transforms(dt, Structure(b"f", s, ns, tz_id))

    def test_native_date_time_zone_id(self, assert_transforms):
        tz = pytz.timezone("Europe/Stockholm")
        dt = datetime.datetime(2018, 10, 12, 11, 37, 41, 474716, tz)
        assert_transforms(
            dt, Structure(b"f", 1539344261, 474716000, "Europe/Stockholm")
        )

    def test_native_date_custom_time_zone_id(self, assert_transforms):
        # custom timezone implementation
        # => driver does not know how to extract a timezone name
        # => falls back to offset + warning
        tz = CustomDstTimezone("Europe/Stockholm")
        dt = datetime.datetime(2018, 10, 12, 11, 37, 41, 474716, tz)
        with unsupported_tzinfo_dehydration_warning(tz):
            assert_transforms(dt, Structure(b"F", 1539344261, 474716000, 7200))

    @pytest.mark.parametrize("fold", (0, 1))
    def test_native_zone_info_zone_id(self, assert_transforms, fold):
        tz = zoneinfo.ZoneInfo("Europe/Berlin")
        dt = datetime.datetime(
            2026, 10, 25, 2, 30, 5, 474716, fold=fold, tzinfo=tz
        )
        seconds = 1792895405  # 2026-10-25 02:30:05 as UNIX timestamp
        assert_transforms(dt, Structure(b"f", seconds, 474716000, tz.key))

    @pytest.mark.parametrize(
        ("dt", "fields"),
        (
            (
                pd.Timestamp(
                    "2018-10-12T11:37:41.474716862+0200", tz="Europe/Stockholm"
                ),
                (1539344261, 474716862, "Europe/Stockholm"),
            ),
            (
                pd.Timestamp(
                    "2018-10-12T10:37:41.474716+0100", tz="Europe/Stockholm"
                ),
                (1539344261, 474716000, "Europe/Stockholm"),
            ),
            (
                # 1972-10-29 02:00:01.001000001+0100 pre DST change
                pd.Timestamp(
                    (1032 * 24 + 2) * 3600 * 1000000000 + 1001000001,
                    tz="Europe/London",
                ),
                ((1032 * 24 + 2) * 3600 + 1, 1000001, "Europe/London"),
            ),
            (
                # 1972-10-29 02:00:01.001000001+0000 post DST change
                pd.Timestamp(
                    (1032 * 24 + 1) * 3600 * 1000000000 + 1001000001,
                    tz="Europe/London",
                ),
                ((1032 * 24 + 2) * 3600 + 1, 1000001, "Europe/London"),
            ),
            (
                pd.Timestamp(
                    "9999-12-31T23:59:59.999999+0100", tz="Etc/GMT-1"
                ),
                (253402300799, 999999000, "Etc/GMT-1"),
            ),
            (
                pd.Timestamp("0001-01-01T00:00:00-0100", tz="Etc/GMT+1"),
                (-62135596800, 0, "Etc/GMT+1"),
            ),
        ),
    )
    @mark_skip_without_optional_dependency(pd)
    def test_pandas_date_time_zone_id(self, dt, fields, assert_transforms):
        assert_transforms(dt, Structure(b"f", *fields))

    def test_duration(self, assert_transforms):
        duration = Duration(months=1, days=2, seconds=3, nanoseconds=4)
        assert_transforms(duration, Structure(b"E", 1, 2, 3, 4))

    @pytest.mark.parametrize(
        ("dsm_in", "dsm_out"),
        (
            ((0, 0, 0), (0, 0, 0)),
            ((1, 2, 3), (1, 2, 3)),
            ((0, -2, -3), (-1, 86397, 999997)),
            ((-1, 2, 300_000), (-1, 2, 300000)),
            ((123456, -2, -345_000), (123455, 86397, 655000)),
            ((-2, -3, -4000), (-3, 86396, 996000)),
            ((-2, 3, 4000), (-2, 3, 4000)),
            ((2, -3, -4000), (1, 86396, 996000)),
            ((-123456, -3, 0), (-123457, 86397, 0)),
        ),
    )
    def test_native_duration(self, dsm_in, dsm_out, assert_transforms):
        days, seconds, microseconds = dsm_in
        duration = datetime.timedelta(
            days=days,
            seconds=seconds,
            microseconds=microseconds,
        )
        days, seconds, microseconds = dsm_out
        expected = Structure(b"E", 0, days, seconds, microseconds * 1000)
        assert_transforms(duration, expected)

    def test_duration_mixed_sign(self, assert_transforms):
        duration = Duration(months=1, days=-2, seconds=3, nanoseconds=4)
        assert_transforms(duration, Structure(b"E", 1, -2, 3, 4))

    def test_native_duration_mixed_sign(self, assert_transforms):
        duration = datetime.timedelta(days=-1, seconds=2, microseconds=3)
        assert_transforms(duration, Structure(b"E", 0, -1, 2, 3000))

    @pytest.mark.parametrize(
        ("value", "expected_fields"),
        (
            (np.timedelta64(1, "Y"), (12, 0, 0, 0)),
            (np.timedelta64(1, "M"), (1, 0, 0, 0)),
            (np.timedelta64(1, "D"), (0, 1, 0, 0)),
            (np.timedelta64(1, "h"), (0, 0, 3600, 0)),
            (np.timedelta64(1, "m"), (0, 0, 60, 0)),
            (np.timedelta64(1, "s"), (0, 0, 1, 0)),
            (np.timedelta64(MAX_INT64, "s"), (0, 0, MAX_INT64, 0)),
            (np.timedelta64(1, "ms"), (0, 0, 0, 1000000)),
            (np.timedelta64(1, "us"), (0, 0, 0, 1000)),
            (np.timedelta64(1, "ns"), (0, 0, 0, 1)),
            (np.timedelta64(_NANO_SECONDS, "ns"), (0, 0, 1, 0)),
            (np.timedelta64(_NANO_SECONDS + 1, "ns"), (0, 0, 1, 1)),
            (np.timedelta64(1000, "ps"), (0, 0, 0, 1)),
            (np.timedelta64(1, "ps"), (0, 0, 0, 0)),
            (np.timedelta64(1000000, "fs"), (0, 0, 0, 1)),
            (np.timedelta64(1, "fs"), (0, 0, 0, 0)),
            (np.timedelta64(1000000000, "as"), (0, 0, 0, 1)),
            (np.timedelta64(1, "as"), (0, 0, 0, 0)),
            (np.timedelta64(-1, "Y"), (-12, 0, 0, 0)),
            (np.timedelta64(-1, "M"), (-1, 0, 0, 0)),
            (np.timedelta64(-1, "D"), (0, -1, 0, 0)),
            (np.timedelta64(-1, "h"), (0, 0, -3600, 0)),
            (np.timedelta64(-1, "m"), (0, 0, -60, 0)),
            (np.timedelta64(-1, "s"), (0, 0, -1, 0)),
            # numpy uses MIN_INT64 to encode NaT
            (np.timedelta64(MIN_INT64 + 1, "s"), (0, 0, MIN_INT64 + 1, 0)),
            (np.timedelta64(-1, "ms"), (0, 0, 0, -1000000)),
            (np.timedelta64(-1, "us"), (0, 0, 0, -1000)),
            (np.timedelta64(-1, "ns"), (0, 0, 0, -1)),
            (np.timedelta64(-_NANO_SECONDS, "ns"), (0, 0, -1, 0)),
            (np.timedelta64(-_NANO_SECONDS - 1, "ns"), (0, 0, -1, -1)),
            (np.timedelta64(-1000, "ps"), (0, 0, 0, -1)),
            (np.timedelta64(-1, "ps"), (0, 0, 0, -1)),
            (np.timedelta64(-1000000, "fs"), (0, 0, 0, -1)),
            (np.timedelta64(-1, "fs"), (0, 0, 0, -1)),
            (np.timedelta64(-1000000000, "as"), (0, 0, 0, -1)),
            (np.timedelta64(-1, "as"), (0, 0, 0, -1)),
        ),
    )
    @mark_skip_without_optional_dependency(np)
    def test_numpy_duration(self, value, expected_fields, assert_transforms):
        assert_transforms(value, Structure(b"E", *expected_fields))

    @mark_skip_without_optional_dependency(np)
    def test_numpy_nat_duration(self, assert_transforms):
        duration = np.timedelta64("NaT", "ns")
        assert_transforms(duration, None)

    @pytest.mark.parametrize(
        ("value", "error"),
        (
            (np.timedelta64((MAX_INT64 // 60) + 1, "m"), ValueError),
            (np.timedelta64((MIN_INT64 // 60), "m"), ValueError),
        ),
    )
    @mark_skip_without_optional_dependency(np)
    def test_numpy_invalid_durations(self, value, error, transformer):
        with pytest.raises(error):
            transformer(value)

    @pytest.mark.parametrize(
        ("value", "expected_fields"),
        (
            (
                pd.Timedelta(
                    days=1,
                    seconds=2,
                    microseconds=3,
                    # pandas stubs omit nanoseconds args
                    nanoseconds=4,  # type: ignore[call-arg]
                ),
                (0, 0, _AVERAGE_SECONDS_IN_DAY + 2, 3004),
            ),
            (
                pd.Timedelta(
                    days=-1,
                    seconds=2,
                    microseconds=3,
                    # pandas stubs omit nanoseconds args
                    nanoseconds=4,  # type: ignore[call-arg]
                ),
                (
                    0,
                    0,
                    -_AVERAGE_SECONDS_IN_DAY + 2 + 1,
                    -_NANO_SECONDS + 3004,
                ),
            ),
        ),
    )
    @mark_skip_without_optional_dependency(pd)
    def test_pandas_duration(self, value, expected_fields, assert_transforms):
        assert_transforms(value, Structure(b"E", *expected_fields))
