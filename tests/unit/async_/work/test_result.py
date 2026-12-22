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

import datetime
import inspect
import logging
import typing as t
import uuid
import warnings
from contextlib import suppress

import mock
import pytest
import pytz

from neo4j import (
    Address,
    AsyncResult,
    EagerResult,
    Record,
    ResultSummary,
    ServerInfo,
    SummaryCounters,
    time as neo4j_time,
)
from neo4j._async_compat.util import AsyncUtil
from neo4j._codec.hydration.bolt.v1 import HydrationHandler
from neo4j._codec.packstream import Structure
from neo4j._data import (
    Node,
    Relationship,
)
from neo4j._debug import NotificationPrinter
from neo4j.exceptions import (
    BrokenRecordError,
    ResultNotSingleError,
)
from neo4j.graph import (
    EntitySetView,
    Graph,
)
from neo4j.warnings import (
    Neo4jDeprecationWarning,
    Neo4jWarning,
)

from ...._async_compat import (
    mark_async_test,
    wrap_async,
)
from ...._optional_deps import (
    HAS_PD,
    mark_skip_with_optional_dependency,
    mark_skip_without_optional_dependency,
    pd,
)


if t.TYPE_CHECKING:
    from ...fixtures.notifications import (
        TRawNotificationFactory,
        TRawStatusNotificationFactory,
        TStatusNotificationFactory,
        TStatusNotificationLegacyFactory,
    )


# https://pandas.pydata.org/docs/user_guide/migration-3-strings.html
PD_STR_DTYPE = (
    "object"
    if not HAS_PD or int(pd.__version__.split(".", 1)[0]) < 3
    else "string"
)


class Records:
    def __init__(self, fields, records):
        self.fields = tuple(fields)
        self.hydration_scope = HydrationHandler().new_hydration_scope()
        self.records = tuple(records)
        assert all(len(self.fields) == len(r) for r in self.records)

        self._hydrate_records()

    def _hydrate_records(self):
        def _hydrate(value):
            if isinstance(value, (list, tuple)):
                value = type(value)(_hydrate(v) for v in value)
            elif isinstance(value, dict):
                value = {k: _hydrate(v) for k, v in value.items()}
            if type(value) in self.hydration_scope.hydration_hooks:
                return self.hydration_scope.hydration_hooks[type(value)](value)
            return value

        self.records = tuple(_hydrate(r) for r in self.records)

    def __len__(self):
        return self.records.__len__()

    def __iter__(self):
        return self.records.__iter__()

    def __getitem__(self, item):
        return self.records.__getitem__(item)


class AsyncConnectionStub:
    class Message:
        def __init__(self, message, *args, **kwargs):
            self.message = message
            self.args = args
            self.kwargs = kwargs

        async def _cb(self, cb_name, *args, **kwargs):
            # print(self.message, cb_name.upper(), args, kwargs)
            cb = self.kwargs.get(cb_name)
            await AsyncUtil.callback(cb, *args, **kwargs)

        async def on_success(self, metadata):
            await self._cb("on_success", metadata)

        async def on_summary(self):
            await self._cb("on_summary")

        async def on_records(self, records):
            await self._cb("on_records", records)

        def __eq__(self, other):
            return self.message == other

        def __repr__(self):
            return f"Message({self.message})"

    def __init__(
        self, records=None, run_meta=None, summary_meta=None, force_qid=False
    ):
        self._multi_result = isinstance(records, (list, tuple))
        if self._multi_result:
            self._records = records
            self._use_qid = True
        else:
            self._records = (records,)
            self._use_qid = force_qid
        self.fetch_idx = 0
        self._qid = -1
        self.record_idxs = [0] * len(self._records)
        self.to_pull = [None] * len(self._records)
        self._exhausted = [False] * len(self._records)
        self.queued = []
        self.sent = []
        self.run_meta = run_meta
        self.summary_meta = summary_meta
        AsyncConnectionStub.server_info.update({"server": "Neo4j/4.3.0"})
        self.unresolved_address = None
        self._new_hydration_scope_called = False

    async def send_all(self):
        self.sent += self.queued
        self.queued = []

    async def fetch_message(self):
        if self.fetch_idx >= len(self.sent):
            pytest.fail("Waits for reply to never sent message")
        msg = self.sent[self.fetch_idx]
        if msg == "RUN":
            self.fetch_idx += 1
            self._qid += 1
            meta = {
                "fields": self._records[self._qid].fields,
                **(self.run_meta or {}),
            }
            if self._use_qid:
                meta.update(qid=self._qid)
            await msg.on_success(meta)
        elif msg == "DISCARD":
            self.fetch_idx += 1
            qid = msg.kwargs.get("qid", -1)
            if qid < 0:
                qid = self._qid
            self.record_idxs[qid] = len(self._records[qid])
            await msg.on_success(self.summary_meta or {})
            await msg.on_summary()
        elif msg == "PULL":
            qid = msg.kwargs.get("qid", -1)
            if qid < 0:
                qid = self._qid
            if self._exhausted[qid]:
                pytest.fail("PULLing exhausted result")
            if self.to_pull[qid] is None:
                n = msg.kwargs.get("n", -1)
                if n < 0:
                    n = len(self._records[qid])
                self.to_pull[qid] = min(
                    n, len(self._records[qid]) - self.record_idxs[qid]
                )
                # if to == len(self._records):
                #     self.fetch_idx += 1
            if self.to_pull[qid] > 0:
                record = self._records[qid][self.record_idxs[qid]]
                self.record_idxs[qid] += 1
                self.to_pull[qid] -= 1
                await msg.on_records([record])
            elif self.to_pull[qid] == 0:
                self.to_pull[qid] = None
                self.fetch_idx += 1
                if self.record_idxs[qid] < len(self._records[qid]):
                    await msg.on_success({"has_more": True})
                else:
                    await msg.on_success(
                        {"bookmark": "foo", **(self.summary_meta or {})}
                    )
                    self._exhausted[qid] = True
                    await msg.on_summary()

    async def fetch_all(self):
        while self.fetch_idx < len(self.sent):
            await self.fetch_message()

    def run(self, *args, **kwargs):
        self.queued.append(AsyncConnectionStub.Message("RUN", *args, **kwargs))

    def discard(self, *args, **kwargs):
        self.queued.append(
            AsyncConnectionStub.Message("DISCARD", *args, **kwargs)
        )

    def pull(self, *args, **kwargs):
        self.queued.append(
            AsyncConnectionStub.Message("PULL", *args, **kwargs)
        )

    server_info = ServerInfo(Address(("bolt://localhost", 7687)), (4, 3))

    def defunct(self):
        return False

    def new_hydration_scope(self):
        class FakeHydrationScope:
            hydration_hooks = None
            dehydration_hooks = None

            def get_graph(self):
                return Graph()

        if len(self._records) > 1:
            return FakeHydrationScope()
        assert not self._new_hydration_scope_called
        assert self._records
        self._new_hydration_scope_called = True
        return self._records[0].hydration_scope


def noop(*_, **__):
    pass


async def fetch_and_compare_all_records(
    result, key, expected_records, method, limit=None
):
    received_records = []
    if method == "for loop":
        async for record in result:
            assert isinstance(record, Record)
            received_records.append([record.data().get(key, None)])
            if limit is not None and len(received_records) == limit:
                break
        if limit is None:
            assert result._exhausted
    elif method == "next":
        n = len(expected_records) if limit is None else limit
        for _ in range(n):
            record = await anext(result)
            received_records.append([record.get(key, None)])
        if limit is None:
            with pytest.raises(StopAsyncIteration):
                await anext(result)
            assert result._exhausted
    elif method == "one iter":
        iter_ = aiter(result)
        n = len(expected_records) if limit is None else limit
        for _ in range(n):
            record = await anext(iter_)
            received_records.append([record.get(key, None)])
        if limit is None:
            with pytest.raises(StopAsyncIteration):
                await anext(iter_)
            assert result._exhausted
    elif method == "new iter":
        n = len(expected_records) if limit is None else limit
        for _ in range(n):
            iter_ = aiter(result)
            record = await anext(iter_)
            received_records.append([record.get(key, None)])
        if limit is None:
            iter_ = aiter(result)
            with pytest.raises(StopAsyncIteration):
                await anext(iter_)
            assert result._exhausted
    else:
        raise ValueError
    assert received_records == expected_records


@pytest.mark.parametrize(
    "method", ("for loop", "next", "one iter", "new iter")
)
@pytest.mark.parametrize(
    "records",
    (
        [],
        [[42]],
        [[1], [2], [3], [4], [5]],
    ),
)
@mark_async_test
async def test_result_iteration(method, records):
    connection = AsyncConnectionStub(records=Records(["x"], records))
    result = AsyncResult(connection, 2, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    await fetch_and_compare_all_records(result, "x", records, method)


@mark_async_test
async def test_result_iteration_mixed_methods():
    records = [[i] for i in range(10)]
    connection = AsyncConnectionStub(records=Records(["x"], records))
    result = AsyncResult(connection, 4, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    iter1 = aiter(result)
    iter2 = aiter(result)

    record = await anext(iter1)
    assert record.get("x") == records[0][0]
    record = await anext(iter2)
    assert record.get("x") == records[1][0]
    record = await anext(iter2)
    assert record.get("x") == records[2][0]
    record = await anext(iter1)
    assert record.get("x") == records[3][0]
    record = await anext(iter1)
    assert record.get("x") == records[4][0]
    record = await anext(result)
    assert record.get("x") == records[5][0]
    record = await anext(iter2)
    assert record.get("x") == records[6][0]
    record = await anext(iter1)
    assert record.get("x") == records[7][0]
    record = await anext(aiter(result))
    assert record.get("x") == records[8][0]
    assert [r.get("x") async for r in result] == [records[9][0]]

    with pytest.raises(StopAsyncIteration):
        await anext(iter1)
    with pytest.raises(StopAsyncIteration):
        await anext(iter2)
    with pytest.raises(StopAsyncIteration):
        await anext(result)
    with pytest.raises(StopAsyncIteration):
        await anext(aiter(result))

    assert [r.get("x") async for r in result] == []


@pytest.mark.parametrize(
    "method", ("for loop", "next", "one iter", "new iter")
)
@pytest.mark.parametrize("invert_fetch", (True, False))
@mark_async_test
async def test_parallel_result_iteration(method, invert_fetch):
    records1 = [[i] for i in range(1, 6)]
    records2 = [[i] for i in range(6, 11)]
    connection = AsyncConnectionStub(
        records=(Records(["x"], records1), Records(["x"], records2))
    )
    result1 = AsyncResult(connection, 2, None, noop, noop, None)
    await result1._run("CYPHER1", {}, None, None, "r", None, None, None)
    result2 = AsyncResult(connection, 2, None, noop, noop, None)
    await result2._run("CYPHER2", {}, None, None, "r", None, None, None)
    if invert_fetch:
        await fetch_and_compare_all_records(result2, "x", records2, method)
        await fetch_and_compare_all_records(result1, "x", records1, method)
    else:
        await fetch_and_compare_all_records(result1, "x", records1, method)
        await fetch_and_compare_all_records(result2, "x", records2, method)


@pytest.mark.parametrize(
    "method", ("for loop", "next", "one iter", "new iter")
)
@pytest.mark.parametrize("invert_fetch", (True, False))
@mark_async_test
async def test_interwoven_result_iteration(method, invert_fetch):
    records1 = [[i] for i in range(1, 10)]
    records2 = [[i] for i in range(11, 20)]
    connection = AsyncConnectionStub(
        records=(Records(["x"], records1), Records(["y"], records2))
    )
    result1 = AsyncResult(connection, 2, None, noop, noop, None)
    await result1._run("CYPHER1", {}, None, None, "r", None, None, None)
    result2 = AsyncResult(connection, 2, None, noop, noop, None)
    await result2._run("CYPHER2", {}, None, None, "r", None, None, None)
    start = 0
    for n in (1, 2, 3, 1, None):
        end = n if n is None else start + n
        if invert_fetch:
            await fetch_and_compare_all_records(
                result2, "y", records2[start:end], method, n
            )
            await fetch_and_compare_all_records(
                result1, "x", records1[start:end], method, n
            )
        else:
            await fetch_and_compare_all_records(
                result1, "x", records1[start:end], method, n
            )
            await fetch_and_compare_all_records(
                result2, "y", records2[start:end], method, n
            )
        start = end


@pytest.mark.parametrize("records", ([[1], [2]], [[1]], []))
@pytest.mark.parametrize("fetch_size", (1, 2))
@mark_async_test
async def test_result_peek(records, fetch_size):
    connection = AsyncConnectionStub(records=Records(["x"], records))
    result = AsyncResult(connection, fetch_size, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    for i in range(len(records) + 1):
        record = await result.peek()
        if i == len(records):
            assert record is None
        else:
            assert isinstance(record, Record)
            assert record.get("x") == records[i][0]
            iter_ = aiter(result)
            await anext(iter_)  # consume the record


@pytest.mark.parametrize("records", ([[1], [2]], [[1]], []))
@pytest.mark.parametrize("fetch_size", (1, 2))
@pytest.mark.parametrize("default", (True, False))
@mark_async_test
async def test_result_single_non_strict(records, fetch_size, default):
    kwargs = {}
    if not default:
        kwargs["strict"] = False

    connection = AsyncConnectionStub(records=Records(["x"], records))
    result = AsyncResult(connection, fetch_size, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    if len(records) == 0:
        assert await result.single(**kwargs) is None
    else:
        if len(records) == 1:
            record = await result.single(**kwargs)
        else:
            with pytest.warns(Warning, match="multiple"):
                record = await result.single(**kwargs)
        assert isinstance(record, Record)
        assert record.get("x") == records[0][0]


@pytest.mark.parametrize("records", ([[1], [2]], [[1]], []))
@pytest.mark.parametrize("fetch_size", (1, 2))
@mark_async_test
async def test_result_single_strict(records, fetch_size):
    connection = AsyncConnectionStub(records=Records(["x"], records))
    result = AsyncResult(connection, fetch_size, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    if len(records) != 1:
        with pytest.raises(ResultNotSingleError) as exc:
            await result.single(strict=True)
        if len(records) == 0:
            assert "no records" in str(exc.value).lower()
        elif len(records) > 1:
            assert "more than one record" in str(exc.value).lower()
    else:
        record = await result.single(strict=True)
        assert len(records) == 1
        assert isinstance(record, Record)
        assert record.get("x") == records[0][0]


@pytest.mark.parametrize(
    "records", ([[1], [2], [3]], [[1]], [], [[i] for i in range(100)])
)
@pytest.mark.parametrize("fetch_size", (1, 2))
@pytest.mark.parametrize("strict", (True, False))
@mark_async_test
async def test_result_single_exhausts_records(records, fetch_size, strict):
    connection = AsyncConnectionStub(records=Records(["x"], records))
    result = AsyncResult(connection, fetch_size, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            await result.single(strict=strict)
    except ResultNotSingleError:
        pass

    assert not result.closed()  # close has nothing to do with being exhausted
    assert [r async for r in result] == []
    assert not result.closed()


@pytest.mark.parametrize(
    "records", ([[1], [2], [3]], [[1]], [], [[i] for i in range(100)])
)
@pytest.mark.parametrize("fetch_size", (1, 2))
@pytest.mark.parametrize("strict", (True, False))
@mark_async_test
async def test_result_fetch(records, fetch_size, strict):
    connection = AsyncConnectionStub(records=Records(["x"], records))
    result = AsyncResult(connection, fetch_size, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    assert await result.fetch(0) == []
    assert await result.fetch(-1) == []
    assert [[r.get("x")] for r in await result.fetch(2)] == records[:2]
    assert [[r.get("x")] for r in await result.fetch(1)] == records[2:3]
    assert [[r.get("x")] async for r in result] == records[3:]


@mark_async_test
async def test_keys_are_available_before_and_after_stream():
    connection = AsyncConnectionStub(records=Records(["x"], [[1], [2]]))
    result = AsyncResult(connection, 1, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    assert list(result.keys()) == ["x"]
    await AsyncUtil.list(result)
    assert list(result.keys()) == ["x"]


@pytest.mark.parametrize("records", ([[1], [2]], [[1]], []))
@pytest.mark.parametrize("consume_one", (True, False))
@pytest.mark.parametrize("summary_meta", (None, {"database": "foobar"}))
@pytest.mark.parametrize("consume_times", (1, 2))
@mark_async_test
async def test_consume(records, consume_one, summary_meta, consume_times):
    connection = AsyncConnectionStub(
        records=Records(["x"], records), summary_meta=summary_meta
    )
    result = AsyncResult(connection, 1, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    if consume_one:
        with suppress(StopAsyncIteration):
            await anext(aiter(result))
    for _ in range(consume_times):
        summary = await result.consume()
        assert isinstance(summary, ResultSummary)
        if summary_meta and "db" in summary_meta:
            assert summary.database == summary_meta["db"]
        else:
            assert summary.database is None
        server_info = summary.server
        assert isinstance(server_info, ServerInfo)
        assert server_info.protocol_version == (4, 3)
        assert isinstance(summary.counters, SummaryCounters)


@pytest.mark.parametrize("t_first", (None, 0, 1, 123456789))
@pytest.mark.parametrize("t_last", (None, 0, 1, 123456789))
@mark_async_test
async def test_time_in_summary(t_first, t_last):
    run_meta = None
    if t_first is not None:
        run_meta = {"t_first": t_first}
    summary_meta = None
    if t_last is not None:
        summary_meta = {"t_last": t_last}
    connection = AsyncConnectionStub(
        records=Records(["n"], [[i] for i in range(100)]),
        run_meta=run_meta,
        summary_meta=summary_meta,
    )

    result = AsyncResult(connection, 1, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    summary = await result.consume()

    if t_first is not None:
        assert isinstance(summary.result_available_after, int)
        assert summary.result_available_after == t_first
    else:
        assert summary.result_available_after is None
    if t_last is not None:
        assert isinstance(summary.result_consumed_after, int)
        assert summary.result_consumed_after == t_last
    else:
        assert summary.result_consumed_after is None
    assert not hasattr(summary, "t_first")
    assert not hasattr(summary, "t_last")


@mark_async_test
async def test_counts_in_summary():
    connection = AsyncConnectionStub(records=Records(["n"], [[1], [2]]))

    result = AsyncResult(connection, 1, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    summary = await result.consume()

    assert isinstance(summary.counters, SummaryCounters)


@pytest.mark.parametrize("query_type", ("r", "w", "rw", "s"))
@mark_async_test
async def test_query_type(query_type):
    connection = AsyncConnectionStub(
        records=Records(["n"], [[1], [2]]), summary_meta={"type": query_type}
    )

    result = AsyncResult(connection, 1, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    summary = await result.consume()

    assert isinstance(summary.query_type, str)
    assert summary.query_type == query_type


@pytest.mark.parametrize("num_records", range(5))
@mark_async_test
async def test_data(num_records):
    connection = AsyncConnectionStub(
        records=Records(["n"], [[i + 1] for i in range(num_records)])
    )

    result = AsyncResult(connection, 1, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    await result._buffer_all()
    records = result._record_buffer.copy()
    assert len(records) == num_records
    expected_data = []
    for i, record in enumerate(records):
        record.data = mock.Mock()
        expected_data.append(f"magic_return_{i}")
        record.data.return_value = expected_data[-1]
    assert await result.data("hello", "world") == expected_data
    for record in records:
        record.data.assert_called_once_with("hello", "world")


@pytest.mark.parametrize(
    "records",
    (
        Records(["n"], []),
        Records(["n"], [[42], [69], [420], [1337]]),
        Records(
            ["n1", "r", "n2"],
            [
                [
                    # Node
                    Structure(
                        b"N", 0, ["Person", "LabelTest1"], {"name": "Alice"}
                    ),
                    # Relationship
                    Structure(b"R", 0, 0, 1, "KNOWS", {"since": 1999}),
                    # Node
                    Structure(
                        b"N", 1, ["Person", "LabelTest2"], {"name": "Bob"}
                    ),
                ]
            ],
        ),
    ),
)
@mark_async_test
async def test_result_graph(records):
    connection = AsyncConnectionStub(records=records)
    result = AsyncResult(connection, 1, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    graph = await result.graph()
    assert isinstance(graph, Graph)
    if records.fields == ("n",):
        assert len(graph.relationships) == 0
        assert len(graph.nodes) == 0
    else:
        # EntitySetView is a little broken. It's a weird mixture of set, dict,
        # and iterable. Let's just test the underlying raw dict
        assert isinstance(graph.nodes, EntitySetView)
        nodes = graph.nodes

        assert set(nodes._entity_dict) == {"0", "1"}
        for key in ("0", 0, 0.0, 0 + 0j):
            if not isinstance(key, str):
                with pytest.raises(KeyError):
                    alice = nodes[key]
            else:
                alice = nodes[key]
            assert isinstance(alice, Node)
            isinstance(alice.labels, frozenset)
            assert alice.labels == {"Person", "LabelTest1"}
            assert set(alice.keys()) == {"name"}
            assert alice["name"] == "Alice"

        for key in ("1", 1, 1.0, 1 + 0j):
            if not isinstance(key, str):
                with pytest.raises(KeyError):
                    bob = nodes[key]
            else:
                bob = nodes[key]
            assert isinstance(bob, Node)
            isinstance(bob.labels, frozenset)
            assert bob.labels == {"Person", "LabelTest2"}
            assert set(bob.keys()) == {"name"}
            assert bob["name"] == "Bob"

        assert isinstance(graph.relationships, EntitySetView)
        rels = graph.relationships

        assert set(rels._entity_dict) == {"0"}

        for key in ("0", 0, 0.0, 0 + 0j):
            if not isinstance(key, str):
                with pytest.raises(KeyError):
                    rel = rels[key]
            else:
                rel = rels[key]
            assert isinstance(rel, Relationship)
            assert rel.nodes == (alice, bob)
            assert rel.type == "KNOWS"
            assert set(rel.keys()) == {"since"}
            assert rel["since"] == 1999


@pytest.mark.parametrize(
    "records",
    (
        Records(["n"], []),
        Records(["n"], [[42], [69], [420], [1337]]),
        Records(
            ["n1", "r", "n2"],
            [
                [
                    # Node
                    Structure(
                        b"N", 0, ["Person", "LabelTest1"], {"name": "Alice"}
                    ),
                    # Relationship
                    Structure(b"R", 0, 0, 1, "KNOWS", {"since": 1999}),
                    # Node
                    Structure(
                        b"N", 1, ["Person", "LabelTest2"], {"name": "Bob"}
                    ),
                ]
            ],
        ),
        Records(["secret_sauce"], [[object()], [object()]]),
    ),
)
@mark_async_test
async def test_to_eager_result(records):
    summary = {"test_to_eager_result": uuid.uuid4()}
    connection = AsyncConnectionStub(records=records, summary_meta=summary)
    result = AsyncResult(connection, 1, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    eager_result = await result.to_eager_result()

    assert isinstance(eager_result, EagerResult)

    assert eager_result.records is eager_result[0]
    assert isinstance(eager_result.records, list)
    assert all(isinstance(r, Record) for r in eager_result.records)
    assert len(eager_result.records) == len(records)
    assert all(
        list(record) == list(raw)
        for record, raw in zip(eager_result.records, records, strict=True)
    )

    assert eager_result.summary is eager_result[1]
    assert isinstance(eager_result.summary, ResultSummary)
    assert (
        eager_result.summary.metadata.get("test_to_eager_result")
        == summary["test_to_eager_result"]
    )

    assert eager_result.keys is eager_result[2]
    assert isinstance(eager_result.keys, list)
    assert all(isinstance(k, str) for k in eager_result.keys)
    assert eager_result.keys == list(records.fields)


@mark_skip_with_optional_dependency(pd)
@mark_async_test
async def test_to_df_requires_pandas():
    connection = AsyncConnectionStub(records=Records(["x"], [[1], [2]]))
    result = AsyncResult(connection, 1, None, noop, noop, None)
    with pytest.raises(ImportError):
        await result.to_df()


@mark_skip_without_optional_dependency(pd)
@pytest.mark.parametrize(
    ("keys", "values", "types", "instances"),
    (
        (["i"], list(zip(range(5), strict=True)), ["int64"], None),
        (
            ["x"],
            list(zip(((n - 0.5) / 5 for n in range(5)), strict=True)),
            ["float64"],
            None,
        ),
        (
            ["s"],
            list(zip(("foo", "bar", "baz", "foobar"), strict=True)),
            [PD_STR_DTYPE],
            None,
        ),
        (["l"], list(zip(([1, 2], [3, 4]), strict=True)), ["object"], None),
        (
            ["n"],
            list(
                zip(
                    (
                        Structure(b"N", 0, ["LABEL_A"], {"a": 1, "b": 2}),
                        Structure(b"N", 2, ["LABEL_B"], {"a": 1, "c": 1.2}),
                        Structure(
                            b"N", 1, ["LABEL_A", "LABEL_B"], {"a": [1, "a"]}
                        ),
                        Structure(
                            b"N",
                            None,
                            ["LABEL_A", "LABEL_B"],
                            {"a": [1, "a"]},
                            "cool_id",
                        ),
                    ),
                    strict=True,
                )
            ),
            ["object"],
            [Node],
        ),
        (
            ["r"],
            list(
                zip(
                    (
                        Structure(b"R", 0, 1, 2, "TYPE", {"a": 1, "b": 2}),
                        Structure(
                            b"R", 420, 1337, 69, "HYPE", {"all memes": True}
                        ),
                        Structure(
                            b"R",
                            None,
                            None,
                            None,
                            "HYPE",
                            {"all memes": True},
                            "420",
                            "1337",
                            "69",
                        ),
                    ),
                    strict=True,
                )
            ),
            ["object"],
            [Relationship],
        ),
    ),
)
@pytest.mark.parametrize("test_default_expand", (True, False))
@mark_skip_without_optional_dependency(pd)
@mark_async_test
async def test_to_df(keys, values, types, instances, test_default_expand):
    connection = AsyncConnectionStub(records=Records(keys, values))
    result = AsyncResult(connection, 1, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    if test_default_expand:
        df = await result.to_df()
    else:
        df = await result.to_df(expand=False)

    assert isinstance(df, pd.DataFrame)
    assert df.keys().to_list() == keys
    assert len(df) == len(values)
    assert df.dtypes.to_list() == types

    expected_df = pd.DataFrame(
        {k: [v[i] for v in values] for i, k in enumerate(keys)}
    )

    if instances:
        for i, k in enumerate(keys):
            assert all(isinstance(v, instances[i]) for v in df[k])
    else:
        assert df.equals(expected_df)


@pytest.mark.parametrize(
    ("keys", "values", "expected_columns", "expected_rows", "expected_types"),
    (
        (
            ["i"],
            list(zip(range(5), strict=True)),
            ["i"],
            [[0], [1], [2], [3], [4]],
            ["int64"],
        ),
        # test variable name escaping
        (
            ["i.[]->.().{}.\\"],
            list(zip(range(5), strict=True)),
            ["i\\.[]->\\.()\\.{}\\.\\\\"],
            [[0], [1], [2], [3], [4]],
            ["int64"],
        ),
        (
            ["x"],
            list(zip(((n - 0.5) / 5 for n in range(5)), strict=True)),
            ["x"],
            [[-0.1], [0.1], [0.3], [0.5], [0.7]],
            ["float64"],
        ),
        (
            ["s"],
            list(zip(("foo", "bar", "baz", "foobar"), strict=True)),
            ["s"],
            [["foo"], ["bar"], ["baz"], ["foobar"]],
            [PD_STR_DTYPE],
        ),
        (
            ["l"],
            list(zip(([1, 2], [3, 4]), strict=True)),
            ["l[].0", "l[].1"],
            [[1, 2], [3, 4]],
            ["int64", "int64"],
        ),
        (
            ["l"],
            list(zip(([1, 2], [3, 4, 5], [6]), strict=True)),
            ["l[].0", "l[].1", "l[].2"],
            [[1, 2, None], [3, 4, 5], [6, None, None]],
            # pandas turns None in int columns into NaN
            # which requires the column to become a float column
            ["int64", "float64", "float64"],
        ),
        (
            ["d"],
            list(
                zip(({"a": 1, "b": 2}, {"a": 3, "b": 4, "": 0}), strict=True)
            ),
            ["d{}.a", "d{}.b", "d{}."],
            [[1, 2, None], [3, 4, 0]],
            ["int64", "int64", "float64"],
        ),
        # test key escaping
        (
            ["d"],
            list(zip(({"a.[]\\{}->.().{}.": 1, "b": 2},), strict=True)),
            ["d{}.a\\.[]\\\\{}->\\.()\\.{}\\.", "d{}.b"],
            [[1, 2]],
            ["int64", "int64"],
        ),
        (
            ["d"],
            list(zip(({"a": 1, "b": 2}, {"a": 3, "c": 4}), strict=True)),
            ["d{}.a", "d{}.b", "d{}.c"],
            [[1, 2, None], [3, None, 4]],
            # pandas turns None in int columns into NaN
            # which requires the column to become a float column
            ["int64", "float64", "float64"],
        ),
        (
            ["x"],
            list(
                zip(
                    ([{"foo": "bar", "baz": [42, 0.1]}, "foobar"],),
                    strict=True,
                )
            ),
            ["x[].0{}.foo", "x[].0{}.baz[].0", "x[].0{}.baz[].1", "x[].1"],
            [["bar", 42, 0.1, "foobar"]],
            [PD_STR_DTYPE, "int64", "float64", PD_STR_DTYPE],
        ),
        (
            ["n"],
            list(
                zip(
                    (
                        Node(
                            None,  # type: ignore[arg-type]
                            "00",
                            0,
                            ["LABEL_A"],
                            {"a": 1, "b": 2, "d": 1},
                        ),
                        Node(
                            None,  # type: ignore[arg-type]
                            "02",
                            2,
                            ["LABEL_B"],
                            {"a": 1, "c": 1.2, "d": 2},
                        ),
                        Node(
                            None,  # type: ignore[arg-type]
                            "01",
                            1,
                            ["LABEL_A", "LABEL_B"],
                            {"a": [1, "a"], "d": 3},
                        ),
                    ),
                    strict=True,
                )
            ),
            [
                "n().element_id",
                "n().labels",
                "n().prop.a",
                "n().prop.b",
                "n().prop.c",
                "n().prop.d",
            ],
            [
                ["00", frozenset(("LABEL_A",)), 1, 2, None, 1],
                ["02", frozenset(("LABEL_B",)), 1, None, 1.2, 2],
                [
                    "01",
                    frozenset(("LABEL_A", "LABEL_B")),
                    [1, "a"],
                    None,
                    None,
                    3,
                ],
            ],
            [PD_STR_DTYPE, "object", "object", "float64", "float64", "int64"],
        ),
        (
            ["r"],
            list(
                zip(
                    (
                        Structure(
                            b"R",
                            0,
                            1,
                            2,
                            "TYPE",
                            {"a": 1, "all memes": False},
                            "r-0",
                            "r-1",
                            "r-2",
                        ),
                        Structure(
                            b"R",
                            420,
                            1337,
                            69,
                            "HYPE",
                            {"all memes": True},
                            "r-420",
                            "r-1337",
                            "r-69",
                        ),
                    ),
                    strict=True,
                )
            ),
            [
                "r->.element_id",
                "r->.start.element_id",
                "r->.end.element_id",
                "r->.type",
                "r->.prop.a",
                "r->.prop.all memes",
            ],
            [
                ["r-0", "r-1", "r-2", "TYPE", 1, False],
                ["r-420", "r-1337", "r-69", "HYPE", None, True],
            ],
            [
                PD_STR_DTYPE,
                PD_STR_DTYPE,
                PD_STR_DTYPE,
                PD_STR_DTYPE,
                "float64",
                "bool",
            ],
        ),
        (
            ["dt"],
            [[neo4j_time.DateTime(2022, 1, 2, 3, 4, 5, 6)]],
            ["dt"],
            [[neo4j_time.DateTime(2022, 1, 2, 3, 4, 5, 6)]],
            ["object"],
        ),
        (
            ["invoice"],
            [
                [{"id": "0007", "name": "A"}],
                [{"name": "B", "id": "0008"}],
            ],
            ["invoice{}.id", "invoice{}.name"],
            [
                ["0007", "A"],
                ["0008", "B"],
            ],
            [PD_STR_DTYPE, PD_STR_DTYPE],
        ),
    ),
)
@mark_skip_without_optional_dependency(pd)
@mark_async_test
async def test_to_df_expand(
    keys, values, expected_columns, expected_rows, expected_types
):
    connection = AsyncConnectionStub(records=Records(keys, values))
    result = AsyncResult(connection, 1, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    df = await result.to_df(expand=True)

    assert isinstance(df, pd.DataFrame)
    assert len(set(expected_columns)) == len(expected_columns)
    assert set(df.keys().to_list()) == set(expected_columns)

    # We don't expect the columns to be in a specific order.
    # Hence, we need to sort them before comparing.
    new_order = [df.keys().get_loc(ex_c) for ex_c in expected_columns]
    expected_rows = [[row[i] for i in new_order] for row in expected_rows]
    expected_types = [expected_types[i] for i in new_order]
    expected_columns = [expected_columns[i] for i in new_order]

    assert len(df) == len(values)
    assert df.dtypes.to_list() == expected_types

    expected_df = pd.DataFrame(expected_rows, columns=expected_columns)
    assert df.equals(expected_df)


DTS_AROUND_SWEDISH_DST_CHANGE: tuple[datetime.datetime, ...] = (
    datetime.datetime(2024, 3, 31, 0, 30, 0),
    datetime.datetime(2024, 3, 31, 1, 30, 0),
    datetime.datetime(2024, 3, 31, 2, 30, 0),
    datetime.datetime(2024, 3, 31, 3, 30, 0),
    datetime.datetime(2024, 10, 27, 0, 30, 0),
    datetime.datetime(2024, 10, 27, 1, 30, 0),
    datetime.datetime(2024, 10, 27, 2, 30, 0),
    datetime.datetime(2024, 10, 27, 3, 30, 0),
)


def _localize(tz: pytz.BaseTzInfo, dt: t.Any) -> t.Any:
    if isinstance(dt, mock.Mock):
        return dt
    return tz.localize(dt)


@pytest.mark.parametrize(
    ("keys", "values", "expected_df"),
    (
        # DateTime
        (
            ["dt"],
            [
                [neo4j_time.DateTime(2022, 1, 2, 3, 4, 5, 6)],
            ],
            pd.DataFrame(
                [[pd.Timestamp("2022-01-02 03:04:05.000000006")]],
                columns=["dt"],
            ),
        ),
        # Date
        (
            ["d"],
            [
                [neo4j_time.Date(2222, 2, 22)],
            ],
            pd.DataFrame(
                [[pd.Timestamp("2222-02-22")]],
                columns=["d"],
            ),
        ),
        # DateTime with timezone
        (
            ["dt_tz"],
            [
                [
                    pytz.timezone("Europe/Stockholm").localize(
                        neo4j_time.DateTime(1970, 1, 1, 0, 0, 0, 0)
                    ),
                ],
            ],
            pd.DataFrame(
                [
                    [
                        _localize(
                            pytz.timezone("Europe/Stockholm"),
                            pd.Timestamp("1970-01-01").as_unit("ns"),
                        )
                    ]
                ],
                columns=["dt_tz"],
            ),
        ),
        # DateTime, Date, DateTime with timezone, and None
        (
            ["mixed"],
            [
                [None],
                [neo4j_time.DateTime(2022, 1, 2, 3, 4, 5, 6)],
                [neo4j_time.Date(2222, 2, 22)],
                [
                    pytz.timezone("Europe/Stockholm").localize(
                        neo4j_time.DateTime(1970, 1, 1, 0, 0, 0, 0)
                    ),
                ],
            ],
            pd.DataFrame(
                [
                    [pd.NaT],
                    [pd.Timestamp("2022-01-02 03:04:05.000000006")],
                    [pd.Timestamp("2222-02-22")],
                    [
                        _localize(
                            pytz.timezone("Europe/Stockholm"),
                            pd.Timestamp("1970-01-01"),
                        ),
                    ],
                ],
                columns=["mixed"],
            ),
        ),
        # DateTime, Date, DateTime with timezone, and None in the middle
        (
            ["mixed"],
            [
                [neo4j_time.DateTime(2022, 1, 2, 3, 4, 5, 6)],
                [neo4j_time.Date(2222, 2, 22)],
                [None],
                [
                    pytz.timezone("Europe/Stockholm").localize(
                        neo4j_time.DateTime(1970, 1, 1, 0, 0, 0, 0)
                    ),
                ],
            ],
            pd.DataFrame(
                [
                    [pd.Timestamp("2022-01-02 03:04:05.000000006")],
                    [pd.Timestamp("2222-02-22")],
                    [pd.NaT],
                    [
                        _localize(
                            pytz.timezone("Europe/Stockholm"),
                            pd.Timestamp("1970-01-01"),
                        ),
                    ],
                ],
                columns=["mixed"],
            ),
        ),
        # DateTime, Date, DateTime with timezone, and None at the end
        (
            ["mixed"],
            [
                [neo4j_time.DateTime(2022, 1, 2, 3, 4, 5, 6)],
                [neo4j_time.Date(2222, 2, 22)],
                [
                    pytz.timezone("Europe/Stockholm").localize(
                        neo4j_time.DateTime(1970, 1, 1, 0, 0, 0, 0)
                    ),
                ],
                [None],
            ],
            pd.DataFrame(
                [
                    [pd.Timestamp("2022-01-02 03:04:05.000000006")],
                    [pd.Timestamp("2222-02-22")],
                    [
                        _localize(
                            pytz.timezone("Europe/Stockholm"),
                            pd.Timestamp("1970-01-01"),
                        ),
                    ],
                    [pd.NaT],
                ],
                columns=["mixed"],
            ),
        ),
        # Column with only None (should not be transformed to NaT)
        (
            ["all_none"],
            [
                [None],
                [None],
            ],
            pd.DataFrame(
                [[None], [None]],
                columns=["all_none"],
            ),
        ),
        # Multiple columns
        (
            ["all_none", "mixed", "n"],
            [
                [
                    None,
                    None,
                    1,
                ],
                [
                    None,
                    neo4j_time.DateTime(2022, 1, 2, 3, 4, 5, 6),
                    1.234,
                ],
            ],
            pd.DataFrame(
                [
                    [
                        None,
                        pd.NaT,
                        1.0,
                    ],
                    [
                        None,
                        pd.Timestamp("2022-01-02 03:04:05.000000006"),
                        1.234,
                    ],
                ],
                columns=["all_none", "mixed", "n"],
            ),
        ),
        # Column with mixed precision Timestamps
        (
            ["mixed_precision"],
            [
                [neo4j_time.DateTime(2000, 1, 1, 0, 0, 0)],
                [neo4j_time.DateTime(2000, 1, 1, 0, 0, 0, 1000000)],
                [neo4j_time.DateTime(2000, 1, 1, 0, 0, 0, 1000)],
                [neo4j_time.DateTime(2000, 1, 1, 0, 0, 0, 1)],
            ],
            pd.DataFrame(
                [
                    [pd.Timestamp("2000-01-01T00:00:00")],
                    [pd.Timestamp("2000-01-01T00:00:00.001")],
                    [pd.Timestamp("2000-01-01T00:00:00.000001")],
                    [pd.Timestamp("2000-01-01T00:00:00.000000001")],
                ],
                columns=["mixed_precision"],
            ),
        ),
        # Difficult timezones
        *(
            (
                ["dt_tz"],
                [
                    [
                        pytz.UTC.localize(
                            neo4j_time.DateTime.from_native(dt)
                        ).astimezone(pytz.timezone("Europe/Stockholm"))
                        + neo4j_time.Duration(nanoseconds=add_ns)
                    ]
                    for dt in DTS_AROUND_SWEDISH_DST_CHANGE
                ],
                pd.DataFrame(
                    [
                        [
                            _localize(pytz.UTC, pd.Timestamp(dt)).astimezone(
                                pytz.timezone("Europe/Stockholm")
                            )
                            + pd.Timedelta(add_ns, unit="ns")
                        ]
                        for dt in DTS_AROUND_SWEDISH_DST_CHANGE
                    ],
                    columns=["dt_tz"],
                ),
            )
            for add_ns in (0, 1)
        ),
    ),
)
@pytest.mark.parametrize("expand", [True, False])
@mark_skip_without_optional_dependency(pd)
@mark_async_test
async def test_to_df_parse_dates(keys, values, expected_df, expand):
    connection = AsyncConnectionStub(records=Records(keys, values))
    result = AsyncResult(connection, 1, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    df = await result.to_df(expand=expand, parse_dates=True)

    pd.testing.assert_frame_equal(df, expected_df)


@pytest.mark.parametrize("nested", [True, False])
@mark_async_test
async def test_broken_hydration(nested):
    value_in = Structure(b"a", "broken")
    if nested:
        value_in = [value_in]
    records_in = Records(["foo", "bar"], [["foobar", value_in]])
    connection = AsyncConnectionStub(records=records_in)
    result = AsyncResult(connection, 1, None, noop, noop, None)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)
    records_out = await AsyncUtil.list(result)
    assert len(records_out) == 1
    record_out = records_out[0]
    assert len(record_out) == 2
    assert record_out[0] == "foobar"
    with pytest.raises(BrokenRecordError) as exc:
        _ = record_out[1]
    cause = exc.value.__cause__
    assert isinstance(cause, ValueError)
    assert repr(b"a") in str(cause)


@pytest.mark.parametrize(
    (
        "notification_severity",
        "notification_category",
        "warn_notification_severity",
        "expected_warning",
    ),
    (
        ("WARNING", "HINT", None, None),
        ("INFORMATION", "HINT", None, None),
        ("INFORMATION", "HINT", "WARNING", None),
        ("WARNING", "HINT", "WARNING", Neo4jWarning),
        ("INFORMATION", "HINT", "INFORMATION", Neo4jWarning),
        ("WARNING", "HINT", "INFORMATION", Neo4jWarning),
        ("WARNING", "DEPRECATION", "WARNING", Neo4jDeprecationWarning),
    ),
)
@mark_async_test
async def test_notification_warning(
    raw_notification_factory: TRawNotificationFactory,
    notification_severity: str,
    notification_category: str,
    warn_notification_severity: str | None,
    expected_warning: type[Warning] | None,
) -> None:
    connection = AsyncConnectionStub(
        records=Records(["foo"], ()),
        summary_meta={
            "notifications": [
                raw_notification_factory(
                    data_overwrite={
                        "severity": notification_severity,
                        "category": notification_category,
                    }
                )
            ]
        },
    )
    result_frame = inspect.currentframe()
    assert result_frame is not None
    result_frame_info = inspect.getframeinfo(result_frame)
    result = AsyncResult(
        connection, 1, warn_notification_severity, noop, noop, None
    )
    if expected_warning is None:
        with warnings.catch_warnings():
            warnings.simplefilter("error")  # assert no warnings are emitted
            await result._run("CYPHER", {}, None, None, "r", None, None, None)
            await result.consume()
    else:
        # Ignore PT031: we don't care which of the calls emits the warning.
        # The warning is only a debugging tool, not meant to be a stable API.
        with pytest.warns(expected_warning) as recording:  # noqa: PT031
            await result._run("CYPHER", {}, None, None, "r", None, None, None)
            await result.consume()
        assert len(recording.list) == 1
        warning = recording.list[0]
        assert warning.category is expected_warning
        assert warning.filename == result_frame_info.filename
        assert warning.lineno == result_frame_info.lineno + 1


@pytest.mark.parametrize("notification_severity", ("INFORMATION", "WARNING"))
@pytest.mark.parametrize(
    "notification_classification",
    (
        "HINT",
        "DEPRECATION",
        "UNRECOGNIZED",
    ),
)
@pytest.mark.parametrize("legacy_input", (True, False))
@mark_async_test
async def test_notification_logging(
    raw_notification_factory: TRawNotificationFactory,
    raw_status_notification_factory: TRawStatusNotificationFactory,
    status_notification_legacy_factory: TStatusNotificationLegacyFactory,
    status_notification_factory: TStatusNotificationFactory,
    notification_severity: str,
    notification_classification: str,
    legacy_input: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    summary_meta: dict[str, t.Any]
    if legacy_input:
        notification_data = raw_notification_factory(
            data_overwrite={
                "severity": notification_severity,
                "category": notification_classification,
            }
        )
        gql_status = status_notification_legacy_factory(notification_data)
        summary_meta = {"notifications": [notification_data]}
    else:
        status_data = raw_status_notification_factory(
            diag_rec_overwrite={
                "_severity": notification_severity,
                "_classification": notification_classification,
            }
        )
        gql_status = status_notification_factory(status_data)
        summary_meta = {"statuses": [status_data]}
    connection = AsyncConnectionStub(
        records=Records(["foo"], ()),
        summary_meta=summary_meta,
    )
    result = AsyncResult(connection, 1, None, noop, noop, None)
    with caplog.at_level(logging.INFO, logger="neo4j.notifications"):
        await result._run("CYPHER", {}, None, None, "r", None, None, None)
        await result.consume()
    assert len(caplog.messages) == 1
    formatted_notification = str(
        NotificationPrinter(gql_status, "CYPHER", one_line=True)
    )
    expected_message = (
        f"Received notification from DBMS server: {formatted_notification}"
    )
    assert caplog.messages[0] == expected_message


@pytest.mark.parametrize(
    "async_cb",
    (True, False) if AsyncUtil.is_async_code else (False,),
)
@pytest.mark.parametrize("resolved_db", (..., None, "resolved_db"))
@mark_async_test
async def test_on_database_callback(async_cb, resolved_db):
    cb_calls = []

    def db_callback(db):
        nonlocal cb_calls
        cb_calls.append(db)

    if async_cb:
        db_callback = wrap_async(db_callback)

    run_meta = {}
    if resolved_db is not ...:
        run_meta["db"] = resolved_db
    connection = AsyncConnectionStub(
        records=Records(["foo"], ()), run_meta=run_meta
    )

    result = AsyncResult(connection, 1, None, noop, noop, db_callback)
    await result._run("CYPHER", {}, None, None, "r", None, None, None)

    if resolved_db in {..., None}:
        assert cb_calls == []
    else:
        assert cb_calls == [resolved_db]
