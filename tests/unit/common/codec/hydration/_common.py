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


import re
import zoneinfo
from datetime import tzinfo

import pytest
import pytz

from neo4j import _typing as t
from neo4j._meta import copy_signature
from neo4j.time import UnsupportedTzinfoWarning


def variable_offset_tzinfo_dehydration_warning(
    tzinfo: tzinfo,
) -> t.AbstractContextManager:
    return pytest.warns(
        UnsupportedTzinfoWarning,
        match=(
            r"\bdatetime\.tzinfo implementations that don't have a fixed UTC "
            r"offset\b.*"
            rf"{re.escape(repr(tzinfo))}.*"
            rf"{re.escape(tzinfo.__class__.__name__)}.*"
            r"\bunexpected or lossy data transmission\b"
        ),
    )


def unsupported_tzinfo_dehydration_warning(
    tzinfo: tzinfo,
) -> t.AbstractContextManager:
    return pytest.warns(
        UnsupportedTzinfoWarning,
        match=(
            r"\bdoes not support\b.*"
            r"\bdatetime.tzinfo implementation\b.*"
            rf"\b{re.escape(tzinfo.__class__.__name__)}\b.*"
            r"\bunexpected or lossy data transmission\b"
        ),
    )


@copy_signature(pytz.FixedOffset)
class CustomFixedOffsetTimzone(tzinfo):
    """
    Fixed offset timezone.

    It behaves exactly like ``pytz.FixedOffset`` (because all logic
    is forwarded to :attr:`._tzinfo`), but it doesn't inherit from it so that
    subclass checks can be performed in tests.
    """

    _tzinfo: pytz.BaseTzInfo

    def __init__(self, *args, **kwargs):
        self._tzinfo = pytz.FixedOffset(*args, **kwargs)

    @copy_signature(tzinfo.utcoffset)
    def utcoffset(self, *args, **kwargs):
        return self._tzinfo.utcoffset(*args, **kwargs)

    @copy_signature(tzinfo.dst)
    def dst(self, *args, **kwargs):
        return self._tzinfo.dst(*args, **kwargs)

    @copy_signature(tzinfo.tzname)
    def tzname(self, *args, **kwargs):
        return self._tzinfo.tzname(*args, **kwargs)

    @copy_signature(tzinfo.fromutc)
    def fromutc(self, *args, **kwargs):
        return self._tzinfo.fromutc(*args, **kwargs)


@copy_signature(pytz.timezone)
class CustomDstTimezone(tzinfo):
    """
    Timezone with daylight saving time.

    It behaves exactly like ``zoneinfo.ZoneInfo`` timezone (because all logic
    is forwarded to :attr:`._tzinfo`), but it doesn't inherit from it so that
    subclass checks can be performed in tests.
    """

    _tzinfo: zoneinfo.ZoneInfo

    def __init__(self, *args, **kwargs):
        self._tzinfo = zoneinfo.ZoneInfo(*args, **kwargs)

    @copy_signature(tzinfo.utcoffset)
    def utcoffset(self, *args, **kwargs):
        return self._tzinfo.utcoffset(*args, **kwargs)

    @copy_signature(tzinfo.dst)
    def dst(self, *args, **kwargs):
        return self._tzinfo.dst(*args, **kwargs)

    @copy_signature(tzinfo.tzname)
    def tzname(self, *args, **kwargs):
        return self._tzinfo.tzname(*args, **kwargs)

    @copy_signature(tzinfo.fromutc)
    def fromutc(self, *args, **kwargs):
        return self._tzinfo.fromutc(*args, **kwargs)
