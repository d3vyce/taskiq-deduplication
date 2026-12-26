"""Tests running tasks through taskiq's own receiver, with other middlewares."""

import asyncio
import datetime
from typing import Annotated

import pytest
from taskiq import (
    BrokerMessage,
    Context,
    InMemoryBroker,
    SimpleRetryMiddleware,
    SmartRetryMiddleware,
    TaskiqDepends,
    TaskiqMiddleware,
)

from taskiq_deduplication import DuplicateTaskError


class QueueBroker(InMemoryBroker):
    """Keeps messages queued until ``run_next`` executes them."""

    def __init__(self) -> None:
        super().__init__()
        self.queue: list[bytes] = []

    async def kick(self, message: BrokerMessage) -> None:
        self.queue.append(message.message)

    async def run_next(self) -> None:
        await self.receiver.callback(self.queue.pop(0))


@pytest.fixture
def broker():
    return QueueBroker()


class TestRetry:
    @pytest.fixture(params=[SimpleRetryMiddleware, SmartRetryMiddleware])
    def retry(self, request):
        return request.param(default_retry_label=True, default_retry_count=3)

    @pytest.fixture(params=["dedup_first", "retry_first"])
    def retry_broker(self, request, broker, middleware, retry):
        order = (
            [middleware, retry]
            if request.param == "dedup_first"
            else [retry, middleware]
        )
        broker.add_middlewares(*order)
        return broker

    async def test_retry_is_queued_and_keeps_the_lock(
        self, retry_broker, middleware, fake_redis
    ):
        attempts = []

        @retry_broker.task(task_name="flaky")
        async def flaky(a: int) -> None:
            attempts.append(a)
            if len(attempts) < 3:
                raise ValueError

        handle = await flaky.kiq(a=1)
        for expected_attempts in (1, 2):
            await retry_broker.run_next()
            assert len(attempts) == expected_attempts
            assert len(retry_broker.queue) == 1
            assert not middleware._heartbeats
            with pytest.raises(DuplicateTaskError) as exc_info:
                await flaky.kiq(a=1)
            assert exc_info.value.holder_task_id == handle.task_id

        await retry_broker.run_next()
        assert attempts == [1, 1, 1]
        assert await fake_redis.keys("*") == []
        await flaky.kiq(a=1)

    async def test_lock_released_when_retries_are_exhausted(
        self, retry_broker, fake_redis
    ):
        @retry_broker.task(task_name="broken")
        async def broken(a: int) -> None:
            raise ValueError

        await broken.kiq(a=1)
        while retry_broker.queue:
            await retry_broker.run_next()
        assert await fake_redis.keys("*") == []

    async def test_retry_keeps_key_when_worker_converts_arguments(self, retry_broker):
        # The receiver parses the ISO string into a datetime, which json.dumps
        # rejects: rebuilding the key would drop deduplication for the retry.
        @retry_broker.task(task_name="dated")
        async def dated(at: datetime.datetime) -> None:
            raise ValueError

        at = "2026-01-01T00:00:00"
        await dated.kiq(at=at)
        await retry_broker.run_next()
        with pytest.raises(DuplicateTaskError):
            await dated.kiq(at=at)


class TestRetryOwnership:
    async def test_retry_does_not_steal_a_lock_owned_by_another_task(
        self, middleware, make_message, make_result
    ):
        first = make_message(task_id="first")
        await middleware.pre_send(first)
        await middleware.post_execute(first, make_result())
        await middleware.pre_send(make_message(task_id="second"))

        retry = make_message(task_id="first", labels=dict(first.labels))
        with pytest.raises(DuplicateTaskError) as exc_info:
            await middleware.pre_send(retry)
        assert exc_info.value.holder_task_id == "second"

    async def test_copied_labels_do_not_bypass_deduplication(
        self, middleware, make_message
    ):
        first = make_message(task_id="first")
        await middleware.pre_send(first)
        with pytest.raises(DuplicateTaskError):
            await middleware.pre_send(
                make_message(task_id="other", labels=dict(first.labels))
            )


class TestOrphanedHeartbeat:
    async def test_heartbeat_stops_when_another_middleware_raises(
        self, broker, middleware, fake_redis
    ):
        class Broken(TaskiqMiddleware):
            async def post_execute(self, message, result) -> None:
                raise RuntimeError("boom")

        # Hooks run in reverse order: Broken raises before the lock is released.
        broker.add_middlewares(middleware, Broken())

        @broker.task(task_name="t")
        async def t() -> None: ...

        await t.kiq()
        with pytest.raises(RuntimeError, match="boom"):
            await asyncio.create_task(broker.run_next())
        (heartbeat,) = middleware._heartbeats.values()
        await asyncio.wait_for(heartbeat, timeout=1)
        assert not middleware._heartbeats
        # The lock is left to expire on its own.
        (key,) = await fake_redis.keys("*")
        assert 0 < await fake_redis.ttl(key) <= middleware.default_ttl

    async def test_redelivered_message_replaces_the_heartbeat(
        self, middleware, make_message
    ):
        message = make_message()
        await middleware.pre_send(message)
        await middleware.pre_execute(message)
        first = middleware._heartbeats[message.task_id]
        await middleware.pre_execute(message)
        assert first.done()
        assert not middleware._heartbeats[message.task_id].done()
        await middleware.shutdown()


class TestRefreshOnStart:
    @pytest.mark.parametrize("heartbeat", [True, False])
    async def test_full_ttl_restored_when_execution_starts(
        self, broker, middleware, fake_redis, heartbeat
    ):
        middleware.heartbeat = heartbeat
        broker.add_middlewares(middleware)
        ttls = []

        @broker.task(task_name="t")
        async def t() -> None:
            (key,) = await fake_redis.keys("*")
            ttls.append(await fake_redis.ttl(key))

        await t.kiq()
        (key,) = await fake_redis.keys("*")
        await fake_redis.expire(key, 5)  # most of the TTL was spent in the queue
        await broker.run_next()
        assert ttls[0] > middleware.default_ttl - 5

    async def test_lock_expired_in_queue_is_taken_back(
        self, middleware, fake_redis, make_message
    ):
        message = make_message()
        await middleware.pre_send(message)
        await fake_redis.flushall()
        await middleware.pre_execute(message)
        assert middleware._heartbeats
        with pytest.raises(DuplicateTaskError):
            await middleware.pre_send(make_message(task_id="other"))
        await middleware.shutdown()

    async def test_lock_lost_to_another_task_is_left_alone(
        self, middleware, fake_redis, make_message, caplog
    ):
        message = make_message()
        await middleware.pre_send(message)
        await fake_redis.flushall()
        await middleware.pre_send(make_message(task_id="other"))
        await middleware.pre_execute(message)
        assert not middleware._heartbeats
        assert "to another task before starting" in caplog.text
        (key,) = await fake_redis.keys("*")
        assert await fake_redis.get(key) == b"other"

    async def test_requeued_task_is_protected_while_running(
        self, broker, middleware, fake_redis
    ):
        broker.add_middlewares(middleware)
        rejected = []

        @broker.task(task_name="t")
        async def t(context: Annotated[Context, TaskiqDepends()]) -> None:
            if "X-Taskiq-requeue" not in context.message.labels:
                await context.requeue()
            with pytest.raises(DuplicateTaskError):
                await t.kiq()
            rejected.append(True)

        await t.kiq()
        await broker.run_next()
        await broker.run_next()
        assert rejected == [True]
        assert await fake_redis.keys("*") == []
