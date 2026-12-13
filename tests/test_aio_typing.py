#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Copyright 2026 Confluent Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

import inspect
import os
import re
import sysconfig

import pytest

import confluent_kafka
from confluent_kafka.aio import AIOConsumer, AIOProducer

# Most AIOConsumer and AIOProducer methods take their type from the Consumer or Producer
# method of the same name, so these tests ask mypy what it sees for both sides instead of
# asserting types written here: a probe module makes the same call on the synchronous and
# on the asyncio client, and the two revealed types must match.
mypy_api = pytest.importorskip("mypy.api")

HEADER = '''\
from typing import List

from confluent_kafka import Consumer, Message, Producer, TopicPartition
from confluent_kafka.aio import AIOConsumer, AIOProducer


async def on_assign(consumer: AIOConsumer, partitions: List[TopicPartition]) -> None:
    await consumer.assign(partitions)


async def on_assign_sync_consumer(consumer: Consumer, partitions: List[TopicPartition]) -> None:
    pass


async def probe(
    c: Consumer, ac: AIOConsumer, p: Producer, ap: AIOProducer, msg: Message, tp: TopicPartition
) -> None:
    await ac.subscribe(['topic'], on_assign=on_assign, on_revoke=on_assign, on_lost=on_assign)
'''

# For each asyncio client: the names of the synchronous and of the asyncio object in the
# probe, the methods whose arguments or result differ from the synchronous method and so
# have a type of their own, and one call of every other public coroutine method.
CLIENTS = {
    AIOConsumer: (
        "c",
        "ac",
        {"subscribe"},
        [
            "poll(1.0)",
            "consume(num_messages=10, timeout=1.0)",
            "unsubscribe()",
            "commit()",
            "commit(asynchronous=False)",
            "commit(message=msg, asynchronous=False)",
            "commit(offsets=[tp])",
            "seek(tp)",
            "pause([tp])",
            "resume([tp])",
            "store_offsets(offsets=[tp])",
            "committed([tp], timeout=1.0)",
            "assign([tp])",
            "unassign()",
            "incremental_assign([tp])",
            "incremental_unassign([tp])",
            "assignment()",
            "position([tp])",
            "consumer_group_metadata()",
            "set_sasl_credentials('user', 'password')",
            "list_topics('topic', timeout=1.0)",
            "cluster_id()",
            "get_watermark_offsets(tp, cached=True)",
            "offsets_for_times([tp])",
            "close()",
        ],
    ),
    AIOProducer: (
        "p",
        "ap",
        {"produce", "poll", "close"},
        [
            "flush(1.0)",
            "purge(in_queue=False)",
            "list_topics('topic', timeout=1.0)",
            "cluster_id()",
            "init_transactions(1.0)",
            "begin_transaction()",
            "send_offsets_to_transaction([tp], c.consumer_group_metadata(), 1.0)",
            "commit_transaction()",
            "abort_transaction(1.0)",
            "set_sasl_credentials('user', 'password')",
        ],
    ),
}

# Calls that the synchronous client would accept and the asyncio client must not: a callback
# that is not a coroutine function, a callback that expects a Consumer, and a synchronous
# client as self.
OTHER_ERRORS = [
    "await ac.subscribe(['topic'], on_assign=lambda consumer, partitions: None)",
    "await ac.subscribe(['topic'], on_assign=on_assign_sync_consumer)",
    "await AIOConsumer.assignment(c)",
    "await AIOProducer.flush(p)",
]


def _passed_on(client):
    """Every public coroutine method of the client that takes its type from the synchronous method."""
    own_type = CLIENTS[client][2]
    return sorted(
        name
        for name, member in vars(client).items()
        if not name.startswith("_") and inspect.iscoroutinefunction(member) and name not in own_type
    )


def _build_probe():
    lines = HEADER.splitlines()
    reveals = {}
    errors = {}

    def add(statement):
        lines.append("    " + statement)
        return len(lines)

    for client, (sync_name, aio_name, _, calls) in CLIENTS.items():
        for call in calls:
            key = f"{client.__name__}.{call}"
            reveals[key] = (add(f"reveal_type({sync_name}.{call})"), add(f"reveal_type(await {aio_name}.{call})"))
        # A method added without a type accepts any argument, and so fails here.
        for method in _passed_on(client):
            errors[f"{client.__name__}.{method}"] = add(f"await {aio_name}.{method}(_no_such_argument=1)")
    for statement in OTHER_ERRORS:
        errors[statement] = add(statement)
    return "\n".join(lines) + "\n", reveals, errors


PROBE, REVEALS, ERRORS = _build_probe()


@pytest.fixture(scope="module")
def mypy_output(tmp_path_factory):
    tmp_path = tmp_path_factory.mktemp("mypy")
    probe = tmp_path / "probe.py"
    probe.write_text(PROBE)

    package_root = os.path.dirname(os.path.dirname(confluent_kafka.__file__))
    site_packages = {sysconfig.get_paths()[name] for name in ("purelib", "platlib")}
    with pytest.MonkeyPatch.context() as mp:
        # mypy finds an installed confluent_kafka by itself and refuses a MYPYPATH that
        # contains site-packages, so the path is only needed for a source tree.
        if package_root not in site_packages:
            mp.setenv("MYPYPATH", package_root)
        out, err, status = mypy_api.run(
            ["--no-incremental", "--follow-imports=silent", "--cache-dir", str(tmp_path / "cache"), str(probe)]
        )
    # 1 means that mypy ran and found the errors that the probe has on purpose.
    assert status == 1, out + err
    return out


def _messages(out, line):
    return re.findall(r"probe\.py:%d: (?:note|error): (.*)" % line, out)


@pytest.mark.parametrize("call", REVEALS)
def test_result_type_is_the_synchronous_result_type(mypy_output, call):
    sync_line, aio_line = REVEALS[call]
    sync_messages = _messages(mypy_output, sync_line)
    assert len(sync_messages) == 1 and sync_messages[0].startswith("Revealed type is"), mypy_output
    assert _messages(mypy_output, aio_line) == sync_messages


@pytest.mark.parametrize("client", CLIENTS, ids=lambda client: client.__name__)
def test_each_method_has_a_call(client):
    called = {call.split("(")[0] for call in CLIENTS[client][3]}
    assert set(_passed_on(client)) == called, "add a call of each new method to CLIENTS"


@pytest.mark.parametrize("statement", ERRORS)
def test_bad_call_is_rejected(mypy_output, statement):
    assert re.search(r"probe\.py:%d: error" % ERRORS[statement], mypy_output), f"{statement}\n{mypy_output}"


def test_only_the_bad_calls_have_errors(mypy_output):
    error_lines = sorted({int(n) for n in re.findall(r"probe\.py:(\d+): error", mypy_output)})
    assert error_lines == sorted(ERRORS.values()), mypy_output


def test_generated_signatures_are_up_to_date():
    pytest.importorskip("black")
    from tools.generate_aio_signatures import main

    assert main(check=True) == 0, "run python3 tools/generate_aio_signatures.py"
