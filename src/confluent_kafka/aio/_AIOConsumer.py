# Copyright 2025 Confluent Inc.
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

import asyncio
import concurrent.futures
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Dict, List, Literal, Optional, Tuple, overload

try:
    from typing import Self
except ImportError:
    # FIXME: drop fallback once we require Python >= 3.11
    from typing_extensions import Self

import confluent_kafka

from . import _common as _common

if TYPE_CHECKING:
    from confluent_kafka import Message, TopicPartition

    _RebalanceCallback = Callable[['AIOConsumer', List[TopicPartition]], Awaitable[None]]


class AIOConsumer:
    """
    Asyncio wrapper around confluent_kafka.Consumer.

    Every method dispatches the underlying blocking Consumer call to a
    thread pool executor and returns an awaitable, so a single AIOConsumer
    can be driven from asyncio code without blocking the event loop.

    librdkafka's Consumer is not thread-safe, so concurrent access to
    the same AIOConsumer instance is serialized rather than allowed to
    race: if a second call arrives while another is still in flight, it
    waits for the first to finish.

    The one exception is re-entrancy: a call made from within a
    callback that this same logical operation triggered (for example,
    on_assign calling assign(), or on_commit calling commit()) is
    recognized as belonging to the same caller and is admitted
    immediately rather than waiting on itself.
    """

    def __init__(
        self,
        consumer_conf: Dict[str, Any],
        max_workers: int = 100,
        executor: Optional[concurrent.futures.Executor] = None,
    ) -> None:
        self._closed = False
        self._owns_executor = False
        if executor is not None:
            # Executor must have at least one worker.
            # At least two workers are needed when calling re-entrant
            # methods from callbacks.
            self.executor = executor
        else:
            if max_workers < 1:
                raise ValueError("max_workers must be at least 1")
            self.executor = concurrent.futures.ThreadPoolExecutor(max_workers=max_workers)
            self._owns_executor = True

        loop = asyncio.get_running_loop()
        wrap_common_callbacks = _common.wrap_common_callbacks
        wrap_conf_callback = _common.wrap_conf_callback
        wrap_common_callbacks(loop, consumer_conf)
        wrap_conf_callback(loop, consumer_conf, 'on_commit')

        self._consumer: confluent_kafka.Consumer = confluent_kafka.Consumer(consumer_conf)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_) -> None:
        await self.close()

    async def _call(self, blocking_task: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        if self._closed:
            raise RuntimeError("Consumer closed")

        # Resolved here, on the event-loop thread, so a re-entrant call reuses
        # the enclosing call's identity -- see _common.ReentryContext.
        identity = _common.ReentryContext.get_or_generate_id()

        # Using the lock, the call gets serialized against any sibling in
        # the same callback invocation dispatched concurrently.
        # For any calls from outside a callback, this value stays None.
        lock = _common.ReentryContext.current_lock()

        # Presented from inside wrapped_task so it is visible to the call it
        # guards, including any re-entrant callback (e.g. on_assign) that
        # blocking_task triggers synchronously before returning.
        def wrapped_task(*task_args: Any, **task_kwargs: Any) -> Any:
            with _common.ReentryContext.active(identity):
                return blocking_task(*task_args, **task_kwargs)

        if lock is None:
            return await _common.async_call(self.executor, wrapped_task, *args, **kwargs)
        async with lock:
            return await _common.async_call(self.executor, wrapped_task, *args, **kwargs)

    def _wrap_callback(
        self,
        loop: asyncio.AbstractEventLoop,
        callback: Callable[..., Any],
        edit_args: Optional[Callable[[Tuple[Any, ...]], Tuple[Any, ...]]] = None,
        edit_kwargs: Optional[Callable[[Any], Any]] = None,
    ) -> Callable[..., Any]:
        return _common.wrap_callback(loop, callback, edit_args=edit_args, edit_kwargs=edit_kwargs)

    def _edit_rebalance_callbacks_args(self, args: Tuple[Any, ...]) -> Tuple[Any, ...]:
        args_list = list(args)
        args_list[0] = self
        return tuple(args_list)

    if TYPE_CHECKING:

        async def subscribe(
            self,
            topics: List[str],
            *,
            on_assign: _RebalanceCallback = ...,
            on_revoke: _RebalanceCallback = ...,
            on_lost: _RebalanceCallback = ...,
        ) -> None:
            """Callbacks are coroutine functions. subscribe() wraps them only when they are keyword arguments."""
            ...

        # BEGIN GENERATED by tools/generate_aio_signatures.py from cimpl.pyi. Do not edit.

        async def poll(self, timeout: float = -1) -> Optional[Message]:
            """See :py:meth:`confluent_kafka.Consumer.poll`."""
            ...

        async def consume(self, num_messages: int = 1, timeout: float = -1) -> List[Message]:
            """See :py:meth:`confluent_kafka.Consumer.consume`."""
            ...

        async def unsubscribe(self) -> None:
            """See :py:meth:`confluent_kafka.Consumer.unsubscribe`."""
            ...

        @overload
        async def commit(self, *, asynchronous: Literal[True] = ...) -> None:
            """See :py:meth:`confluent_kafka.Consumer.commit`."""
            ...

        @overload
        async def commit(self, *, asynchronous: Literal[False]) -> List[TopicPartition]:
            """See :py:meth:`confluent_kafka.Consumer.commit`."""
            ...

        @overload
        async def commit(self, *, message: Message, asynchronous: Literal[True] = ...) -> None:
            """See :py:meth:`confluent_kafka.Consumer.commit`."""
            ...

        @overload
        async def commit(self, *, message: Message, asynchronous: Literal[False]) -> List[TopicPartition]:
            """See :py:meth:`confluent_kafka.Consumer.commit`."""
            ...

        @overload
        async def commit(self, *, offsets: List[TopicPartition], asynchronous: Literal[True] = ...) -> None:
            """See :py:meth:`confluent_kafka.Consumer.commit`."""
            ...

        @overload
        async def commit(self, *, offsets: List[TopicPartition], asynchronous: Literal[False]) -> List[TopicPartition]:
            """See :py:meth:`confluent_kafka.Consumer.commit`."""
            ...

        async def commit(self, *args: Any, **kwargs: Any) -> Any:
            """See :py:meth:`confluent_kafka.Consumer.commit`."""
            ...

        async def close(self) -> None:
            """See :py:meth:`confluent_kafka.Consumer.close`."""
            ...

        async def seek(self, partition: TopicPartition) -> None:
            """See :py:meth:`confluent_kafka.Consumer.seek`."""
            ...

        async def pause(self, partitions: List[TopicPartition]) -> None:
            """See :py:meth:`confluent_kafka.Consumer.pause`."""
            ...

        async def resume(self, partitions: List[TopicPartition]) -> None:
            """See :py:meth:`confluent_kafka.Consumer.resume`."""
            ...

        async def store_offsets(
            self, message: Optional['Message'] = None, offsets: Optional[List[TopicPartition]] = None
        ) -> None:
            """See :py:meth:`confluent_kafka.Consumer.store_offsets`."""
            ...

        async def committed(self, partitions: List[TopicPartition], timeout: float = -1) -> List[TopicPartition]:
            """See :py:meth:`confluent_kafka.Consumer.committed`."""
            ...

        async def assign(self, partitions: List[TopicPartition]) -> None:
            """See :py:meth:`confluent_kafka.Consumer.assign`."""
            ...

        async def unassign(self) -> None:
            """See :py:meth:`confluent_kafka.Consumer.unassign`."""
            ...

        async def incremental_assign(self, partitions: List[TopicPartition]) -> None:
            """See :py:meth:`confluent_kafka.Consumer.incremental_assign`."""
            ...

        async def incremental_unassign(self, partitions: List[TopicPartition]) -> None:
            """See :py:meth:`confluent_kafka.Consumer.incremental_unassign`."""
            ...

        async def assignment(self) -> List[TopicPartition]:
            """See :py:meth:`confluent_kafka.Consumer.assignment`."""
            ...

        async def position(self, partitions: List[TopicPartition]) -> List[TopicPartition]:
            """See :py:meth:`confluent_kafka.Consumer.position`."""
            ...

        async def consumer_group_metadata(self) -> Any:
            """See :py:meth:`confluent_kafka.Consumer.consumer_group_metadata`."""
            ...

        async def set_sasl_credentials(self, username: str, password: str) -> None:
            """See :py:meth:`confluent_kafka.Consumer.set_sasl_credentials`."""
            ...

        async def list_topics(self, topic: Optional[str] = None, timeout: float = -1) -> Any:
            """See :py:meth:`confluent_kafka.Consumer.list_topics`."""
            ...

        async def cluster_id(self, timeout: float = -1) -> str:
            """See :py:meth:`confluent_kafka.Consumer.cluster_id`."""
            ...

        async def get_watermark_offsets(
            self, partition: TopicPartition, timeout: float = -1, cached: bool = False
        ) -> Tuple[int, int]:
            """See :py:meth:`confluent_kafka.Consumer.get_watermark_offsets`."""
            ...

        async def offsets_for_times(
            self, partitions: List[TopicPartition], timeout: float = -1
        ) -> List[TopicPartition]:
            """See :py:meth:`confluent_kafka.Consumer.offsets_for_times`."""
            ...

        # END GENERATED

    else:

        async def poll(self, *args: Any, **kwargs: Any) -> Any:
            """
            Polls for a single message from the subscribed topics.

            Performance Note:
                For high-throughput applications, prefer consume() over poll():
                consume() can retrieve multiple messages per call and amortize the
                async overhead across the entire batch.

                On the other hand, poll() retrieves one message per call, which means
                the ThreadPoolExecutor overhead is applied to each individual message.
                This can result in lower throughput compared to the synchronous
                consumer.poll() due to the async coordination overhead not being
                amortized.

            """
            return await self._call(self._consumer.poll, *args, **kwargs)

        async def consume(self, *args: Any, **kwargs: Any) -> Any:
            """
            Consumes a batch of messages from the subscribed topics.

            Performance Note:
                This method is recommended for high-throughput applications.

                By retrieving multiple messages per ThreadPoolExecutor call, the async
                coordination overhead is shared across all messages in the batch,
                resulting in much better throughput compared to repeated poll() calls.
            """
            return await self._call(self._consumer.consume, *args, **kwargs)

        async def subscribe(self, *args: Any, **kwargs: Any) -> Any:
            loop = asyncio.get_running_loop()
            for callback in ['on_assign', 'on_revoke', 'on_lost']:
                if callback in kwargs:
                    kwargs[callback] = self._wrap_callback(
                        loop, kwargs[callback], self._edit_rebalance_callbacks_args
                    )  # noqa: E501
            return await self._call(self._consumer.subscribe, *args, **kwargs)

        async def unsubscribe(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.unsubscribe, *args, **kwargs)

        async def commit(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.commit, *args, **kwargs)

        async def close(self, *args: Any, **kwargs: Any) -> Any:
            try:
                return await self._call(self._consumer.close, *args, **kwargs)
            finally:
                self._closed = True
                if self._owns_executor:
                    await asyncio.get_running_loop().run_in_executor(None, self.executor.shutdown, True)

        async def seek(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.seek, *args, **kwargs)

        async def pause(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.pause, *args, **kwargs)

        async def resume(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.resume, *args, **kwargs)

        async def store_offsets(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.store_offsets, *args, **kwargs)

        async def committed(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.committed, *args, **kwargs)

        async def assign(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.assign, *args, **kwargs)

        async def unassign(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.unassign, *args, **kwargs)

        async def incremental_assign(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.incremental_assign, *args, **kwargs)

        async def incremental_unassign(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.incremental_unassign, *args, **kwargs)

        async def assignment(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.assignment, *args, **kwargs)

        async def position(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.position, *args, **kwargs)

        async def consumer_group_metadata(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.consumer_group_metadata, *args, **kwargs)

        async def set_sasl_credentials(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.set_sasl_credentials, *args, **kwargs)

        async def list_topics(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.list_topics, *args, **kwargs)

        async def cluster_id(self, *args: Any, **kwargs: Any) -> str:
            """
            Request the id of the cluster the consumer is connected to. See :py:func:`Consumer.cluster_id`.

            *This API is experimental and subject to incompatible changes in future versions of the library.*
            """
            return await self._call(self._consumer.cluster_id, *args, **kwargs)

        async def get_watermark_offsets(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.get_watermark_offsets, *args, **kwargs)

        async def offsets_for_times(self, *args: Any, **kwargs: Any) -> Any:
            return await self._call(self._consumer.offsets_for_times, *args, **kwargs)
