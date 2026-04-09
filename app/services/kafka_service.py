import logging
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient

from app.cache.redis_client import RedisCache
from app.core.config import Settings
from app.core.retry import run_with_retry
from app.models.kafka import ConsumerGroupLagResponse, ConsumerGroupsResponse, PartitionLag

logger = logging.getLogger(__name__)


class KafkaService:
    GROUPS_CACHE_KEY = "kafka:groups"
    GROUP_LAG_CACHE_PREFIX = "kafka:lag:"

    def __init__(self, settings: Settings, cache: RedisCache) -> None:
        self._settings = settings
        self._cache = cache

    def _admin_client(self) -> AIOKafkaAdminClient:
        return AIOKafkaAdminClient(
            bootstrap_servers=self._settings.kafka_bootstrap_servers,
            request_timeout_ms=self._settings.kafka_request_timeout_seconds * 1000,
        )

    def _consumer(self) -> AIOKafkaConsumer:
        return AIOKafkaConsumer(
            bootstrap_servers=self._settings.kafka_bootstrap_servers,
            enable_auto_commit=False,
        )

    async def _list_consumer_groups_live(self) -> list[str]:
        admin = self._admin_client()
        await admin.start()
        try:
            raw_groups = await admin.list_consumer_groups()
        finally:
            await admin.close()

        groups: set[str] = set()
        for item in raw_groups:
            group_id: str | None = None
            if isinstance(item, tuple) and item:
                group_id = str(item[0])
            elif hasattr(item, "group"):
                group_id = str(getattr(item, "group"))
            elif hasattr(item, "group_id"):
                group_id = str(getattr(item, "group_id"))

            if group_id:
                groups.add(group_id)

        return sorted(groups)

    async def _fetch_group_lag_live(self, group_id: str) -> ConsumerGroupLagResponse:
        admin = self._admin_client()
        consumer = self._consumer()

        await admin.start()
        await consumer.start()

        try:
            committed_offsets = await admin.list_consumer_group_offsets(group_id=group_id)
            partitions = list(committed_offsets.keys())

            if not partitions:
                return ConsumerGroupLagResponse(
                    group=group_id,
                    partitions=[],
                    total_lag=0,
                    cached_at=datetime.now(timezone.utc),
                    source="redis",
                )

            latest_offsets = await consumer.end_offsets(partitions)

            lag_partitions: list[PartitionLag] = []
            total_lag = 0

            for topic_partition, offset_data in committed_offsets.items():
                committed_offset = int(getattr(offset_data, "offset", -1))
                effective_committed = committed_offset if committed_offset >= 0 else 0
                latest_offset = int(latest_offsets.get(topic_partition, 0))
                lag = max(latest_offset - effective_committed, 0)
                total_lag += lag

                lag_partitions.append(
                    PartitionLag(
                        topic=topic_partition.topic,
                        partition=topic_partition.partition,
                        committed_offset=effective_committed,
                        latest_offset=latest_offset,
                        lag=lag,
                    )
                )

            return ConsumerGroupLagResponse(
                group=group_id,
                partitions=lag_partitions,
                total_lag=total_lag,
                cached_at=datetime.now(timezone.utc),
                source="redis",
            )
        finally:
            await consumer.stop()
            await admin.close()

    async def refresh_all_group_lag_cache(self) -> None:
        async def list_groups_op() -> list[str]:
            return await self._list_consumer_groups_live()

        groups = await run_with_retry(
            action_name="kafka_group_list",
            operation=list_groups_op,
            timeout_seconds=self._settings.kafka_request_timeout_seconds,
        )

        await self._cache.set_json(
            self.GROUPS_CACHE_KEY,
            {
                "groups": groups,
                "cached_at": datetime.now(timezone.utc).isoformat(),
                "source": "redis",
            },
        )

        if not groups:
            logger.info("No Kafka consumer groups discovered")
            return

        for group_id in groups:
            try:
                async def lag_operation() -> ConsumerGroupLagResponse:
                    return await self._fetch_group_lag_live(group_id)

                lag_data = await run_with_retry(
                    action_name=f"kafka_group_lag_{group_id}",
                    operation=lag_operation,
                    timeout_seconds=self._settings.kafka_request_timeout_seconds,
                )

                await self._cache.set_json(
                    f"{self.GROUP_LAG_CACHE_PREFIX}{group_id}",
                    lag_data.model_dump(mode="json"),
                )
            except Exception as exc:
                logger.exception("Failed to cache lag for group '%s': %s", group_id, exc)

        logger.info("Kafka lag cache refreshed for %d groups", len(groups))

    async def get_cached_group_lag(self, group_id: str) -> ConsumerGroupLagResponse | None:
        payload = await self._cache.get_json(f"{self.GROUP_LAG_CACHE_PREFIX}{group_id}")
        if payload is None:
            return None

        return ConsumerGroupLagResponse.model_validate(payload)

    async def get_cached_groups(self) -> ConsumerGroupsResponse | None:
        payload = await self._cache.get_json(self.GROUPS_CACHE_KEY)
        if payload is None:
            return None

        return ConsumerGroupsResponse.model_validate(payload)

    async def get_total_cached_lag(self) -> int:
        groups_payload = await self.get_cached_groups()
        if groups_payload is None:
            return 0

        total_lag = 0
        for group_id in groups_payload.groups:
            lag_payload = await self._cache.get_json(f"{self.GROUP_LAG_CACHE_PREFIX}{group_id}")
            if lag_payload is None:
                continue
            total_lag += int(lag_payload.get("total_lag", 0))

        return total_lag
