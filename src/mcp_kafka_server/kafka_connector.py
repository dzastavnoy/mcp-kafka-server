"""Kafka Connector — обёртка над confluent-kafka для MCP-сервера."""

from __future__ import annotations

import logging
import time
import uuid
from typing import Any, Optional

import httpx
from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import (
    AdminClient,
    NewTopic,
)

from mcp_kafka_server.config import AppConfig

logger = logging.getLogger(__name__)


class KafkaConnector:
    """Централизованный коннектор для работы с Kafka."""

    def __init__(
        self,
        config: AppConfig,
        connect_url: Optional[str] = None,
    ):
        self._config = config
        self._connect_url = connect_url
        self._producer: Optional[Producer] = None
        self._admin: Optional[AdminClient] = None
        self._consumer: Optional[Consumer] = None

    # ------------------------------------------------------------------
    # Property-доступы (ленивая инициализация)
    # ------------------------------------------------------------------

    @property
    def producer(self) -> Producer:
        if self._producer is None:
            self._producer = Producer(self._config.kafka.to_kafka_config())
            logger.info("Producer initialized")
        return self._producer

    @property
    def admin_client(self) -> AdminClient:
        if self._admin is None:
            self._admin = AdminClient(self._config.kafka.to_kafka_config())
            logger.info("AdminClient initialized")
        return self._admin

    @property
    def consumer(self) -> Consumer:
        if self._consumer is None:
            cfg = self._config.kafka.to_kafka_config()
            cfg.update({
                "group.id": self._config.consumer.group_id,
                "auto.offset.reset": self._config.consumer.auto_offset_reset,
                "enable.auto.commit": self._config.consumer.enable_auto_commit,
                "max.poll.records": self._config.consumer.max_poll_records,
            })
            self._consumer = Consumer(cfg)
            logger.info("Consumer initialized")
        return self._consumer

    # ------------------------------------------------------------------
    # Topic operations
    # ------------------------------------------------------------------

    def list_topics(self, timeout: float = 5.0) -> list[str]:
        """Вернуть список имён всех тем."""
        md = self.admin_client.list_topics(timeout=timeout)
        return list(md.topics.keys())

    def create_topic(
        self,
        topic: str,
        num_partitions: int = 1,
        replication_factor: int = 1,
        config: Optional[dict[str, str]] = None,
    ) -> bool:
        """Создать новую тему. Возвращает True при успехе."""
        topic_config: dict[str, Any] = {"num.partitions": num_partitions}
        if replication_factor:
            topic_config["replication.factor"] = replication_factor
        if config:
            topic_config.update(config)

        new_topic = NewTopic(
            topic=topic,
            num_partitions=num_partitions,
            replication_factor=replication_factor,
            config=config or {},
        )
        futures = self.admin_client.create_topics([new_topic])
        for topic_name, future in futures.items():
            try:
                future.result()
                logger.info("Topic '%s' created successfully", topic_name)
                return True
            except KafkaException as e:
                if e.code() == 0x12:  # TOPIC_ALREADY_EXISTS
                    logger.warning("Topic '%s' already exists", topic_name)
                    return True
                logger.error("Failed to create topic '%s': %s", topic_name, e)
                raise
        return False

    def delete_topic(self, topic: str) -> bool:
        """Удалить тему. Возвращает True при успехе."""
        md = self.admin_client.list_topics(timeout=5.0)
        if topic not in md.topics:
            logger.warning("Topic '%s' does not exist", topic)
            return False

        futures = self.admin_client.delete_topics([topic])
        for topic_name, future in futures.items():
            try:
                future.result()
                logger.info("Topic '%s' deleted", topic_name)
                return True
            except KafkaException as e:
                logger.error("Failed to delete topic '%s': %s", topic_name, e)
                raise
        return False

    def describe_topic(self, topic: str) -> dict[str, Any]:
        """Получить детальную информацию о теме."""
        md = self.admin_client.list_topics(timeout=5.0)
        if topic not in md.topics:
            return {"error": f"Topic '{topic}' not found"}

        t = md.topics[topic]
        partitions = {}
        for pid, p in t.partitions.items():
            partitions[str(pid)] = {
                "replicas": list(p.replicas) if p.replicas else [],
                "isr": list(p.isrs) if p.isrs else [],
                "error": p.error.str() if p.error else None,
            }
        return {
            "topic": topic,
            "partitions": partitions,
            "partition_count": len(partitions),
        }

    # ------------------------------------------------------------------
    # Producer operations
    # ------------------------------------------------------------------

    def produce_message(
        self,
        topic: str,
        value: Any = None,
        key: Optional[str] = None,
        headers: Optional[list[tuple[str, bytes]]] = None,
        partition: Optional[int] = None,
        timestamp: Optional[int] = None,
    ) -> dict[str, Any]:
        """Отправить одно сообщение. Возвращает метаданные."""
        # Конвертируем partition: None -> -1 (auto), число -> int
        p = -1 if partition is None else int(partition)

        # Конвертируем timestamp: None -> 0 (текущее время)
        ts = timestamp if timestamp is not None else 0

        # Используем callback для получения метаданных доставки
        report: dict[str, Any] = {}

        def delivery_report(err, msg):
            if err:
                report["error"] = str(err)
            else:
                report["topic"] = msg.topic()
                report["partition"] = msg.partition()
                report["offset"] = msg.offset()
                ts_type, ts_val = msg.timestamp()
                report["timestamp"] = ts_val if ts_type != -1 else None
                report["key"] = msg.key().decode("utf-8") if msg.key() else None

        self.producer.produce(
            topic=topic,
            value=str(value) if value else None,
            key=key,
            headers=headers,
            partition=p,
            timestamp=ts,
            callback=delivery_report,
        )

        # Ждём доставки
        self.producer.poll(0)
        self.producer.flush()

        if "error" in report:
            raise KafkaException(KafkaError(1, report["error"]))

        return {
            "topic": report.get("topic", topic),
            "partition": report.get("partition", -1),
            "offset": report.get("offset", -1),
            "timestamp": report.get("timestamp"),
            "key": key,
        }

    def produce_batch(
        self,
        topic: str,
        messages: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        """Отправить пакет сообщений. Возвращает результаты."""
        results: list[dict[str, Any]] = []
        for msg_data in messages:
            try:
                # Convert headers dict to list of (key, bytes) tuples
                raw_headers = msg_data.get("headers")
                hdrs = (
                    [(k, str(v).encode("utf-8")) for k, v in raw_headers.items()]
                    if isinstance(raw_headers, dict)
                    else raw_headers
                )
                # Явно конвертируем partition в int
                part = msg_data.get("partition")
                # Извлекаем timestamp
                ts = msg_data.get("timestamp")
                result = self.produce_message(
                    topic=topic,
                    value=msg_data.get("value"),
                    key=msg_data.get("key"),
                    headers=hdrs,
                    partition=part,
                    timestamp=ts,
                )
                results.append({"status": "ok", **result})
            except KafkaException as e:
                results.append({"status": "error", "error": str(e)})
            except Exception as e:
                results.append({"status": "error", "error": str(e)})
        self.producer.flush()
        return results

    # ------------------------------------------------------------------
    # Consumer operations
    # ------------------------------------------------------------------

    def consume_messages(
        self,
        topic: str,
        max_messages: int = 100,
        timeout_ms: int = 5000,
    ) -> list[dict[str, Any]]:
        """Прочитать сообщения из темы. Создаёт временного consumer."""
        cfg = self._config.kafka.to_kafka_config()
        cfg.update({
            "group.id": f"mcp-consume-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })
        temp_consumer = Consumer(cfg)
        try:
            temp_consumer.subscribe([topic])
            messages = []
            count = 0
            timeout_sec = timeout_ms / 1000.0

            while count < max_messages:
                msg = temp_consumer.poll(timeout=timeout_sec)
                if msg is None:
                    break
                if msg.error():
                    logger.warning("Consumer error: %s", msg.error())
                    continue

                messages.append(self._message_to_dict(msg))
                count += 1

            return messages
        finally:
            temp_consumer.close()

    def get_topic_offsets(
        self,
        topic: str,
    ) -> dict[str, Any]:
        """Получить earliest/latest offsets по партициям."""
        md = self.admin_client.list_topics(timeout=5.0)
        if topic not in md.topics:
            return {"error": f"Topic '{topic}' not found"}

        t = md.topics[topic]
        partitions = [
            TopicPartition(topic, pid) for pid in t.partitions
        ]
        result = {}
        for tp in partitions:
            try:
                lo, hi = self.consumer.get_watermark_offsets(tp)
                result[str(tp.partition)] = {
                    "low": lo,
                    "high": hi,
                    "count": hi - lo,
                }
            except Exception as e:
                result[str(tp.partition)] = {"error": str(e)}
        return result

    def describe_consumer_group(
        self,
        group_id: str,
    ) -> dict[str, Any]:
        """Описать группу консюмеров (через AdminClient)."""
        result: dict[str, Any] = {"group_id": group_id}

        try:
            # Get committed offsets for the group
            committed = self.admin_client.list_consumer_group_offsets(
                group_id=group_id,
                timeout=5.0,
            )
            if not hasattr(committed, '__iter__'):
                result["note"] = "Group not found or has no committed offsets"
                return result

            partitions_info = []
            total_lag = 0
            for tp_key, offset_meta in committed.items():
                tp = TopicPartition(tp_key.topic, tp_key.partition)
                committed_offset = offset_meta.offset if offset_meta.offset else 0
                try:
                    _, end_offset = self.consumer.get_watermark_offsets(tp)
                except Exception:
                    end_offset = 0
                lag = max(0, end_offset - committed_offset)
                total_lag += lag
                partitions_info.append({
                    "topic": tp_key.topic,
                    "partition": tp_key.partition,
                    "committed_offset": committed_offset,
                    "end_offset": end_offset,
                    "lag": lag,
                })

            result["partitions"] = partitions_info
            result["total_lag"] = total_lag
            result["partition_count"] = len(partitions_info)
        except KafkaException as e:
            result["error"] = str(e)
            result["note"] = "Group may not exist or is not a consumer group"
        except Exception as e:
            result["error"] = str(e)

        return result

    # ------------------------------------------------------------------
    # Cluster info
    # ------------------------------------------------------------------

    def cluster_info(self) -> dict[str, Any]:
        """Получить информацию о кластере Kafka."""
        md = self.admin_client.list_topics(timeout=5.0)
        brokers = []
        for b in md.brokers.values():
            brokers.append({
                "id": b.id,
                "host": b.host,
                "port": b.port,
            })
        return {
            "brokers": brokers,
            "topic_count": len(md.topics),
            "topics": list(md.topics.keys()),
        }

    # ------------------------------------------------------------------
    # Spec methods: diagnostics
    # ------------------------------------------------------------------

    def get_cluster_health(self) -> dict[str, Any]:
        """
        Метод 1: get_cluster_health — общий статус брокеров и проблемные партиции.
        Возвращает компактный JSON со статусом кластера.
        """
        md = self.admin_client.list_topics(timeout=5.0)
        brokers = []
        for b in md.brokers.values():
            brokers.append({
                "id": b.id,
                "host": b.host,
                "port": b.port,
            })

        offline_partitions = 0
        under_replicated_partitions = 0
        topic_partition_details = []

        for topic_name, topic_md in md.topics.items():
            # Пропускаем внутренние топики
            if topic_name.startswith("_"):
                continue
            for pid, p in topic_md.partitions.items():
                leader = p.leader if hasattr(p, 'leader') else -1
                replicas = list(p.replicas) if p.replicas else []
                isrs = list(p.isr) if hasattr(p, 'isr') and p.isr else []
                is_offline = leader == -1
                is_under_replicated = len(isrs) < len(replicas)
                if is_offline:
                    offline_partitions += 1
                if is_under_replicated:
                    under_replicated_partitions += 1
                topic_partition_details.append({
                    "topic": topic_name,
                    "partition": pid,
                    "leader": leader,
                    "replicas": replicas,
                    "isrs": isrs,
                    "status": "offline" if is_offline else (
                        "under-replicated" if is_under_replicated else "ok"
                    ),
                })

        return {
            "brokers": brokers,
            "broker_count": len(brokers),
            "offline_partitions": offline_partitions,
            "under_replicated_partitions": under_replicated_partitions,
            "total_topics": len([t for t in md.topics.keys() if not t.startswith("_")]),
            "topic_partitions": topic_partition_details[:100],  # Limit output
        }

    def list_partitions(
        self,
        topic_filter: str = "",
        only_unhealthy: bool = False,
    ) -> list[dict[str, Any]]:
        """
        Метод 2: list_partitions — список партиций с фильтрацией.
        """
        md = self.admin_client.list_topics(timeout=5.0)
        result = []

        for topic_name, topic_md in md.topics.items():
            # Пропускаем внутренние топики
            if topic_name.startswith("_") and not topic_filter:
                continue
            # Фильтр по имени
            if topic_filter and topic_filter not in topic_name:
                continue

            for pid, p in topic_md.partitions.items():
                leader = p.leader if hasattr(p, 'leader') else -1
                replicas = list(p.replicas) if p.replicas else []
                isrs = list(p.isr) if hasattr(p, 'isr') and p.isr else []
                is_unhealthy = leader == -1 or len(isrs) < len(replicas)

                if only_unhealthy and not is_unhealthy:
                    continue

                result.append({
                    "topic": topic_name,
                    "partition": pid,
                    "leader": leader,
                    "replicas": replicas,
                    "isrs": isrs,
                    "status": "unhealthy" if is_unhealthy else "healthy",
                })

        return result

    def describe_partition(
        self,
        topic: str,
        partition: int,
    ) -> dict[str, Any]:
        """
        Метод 3: describe_partition — детальная диагностика партиции.
        """
        try:
            md = self.admin_client.list_topics(timeout=5.0)
            if topic not in md.topics:
                return {"error": f"Topic '{topic}' not found"}

            p = md.topics[topic].partitions.get(partition)
            if p is None:
                return {"error": f"Partition {partition} not found in topic '{topic}'"}

            leader = p.leader if hasattr(p, 'leader') else -1
            replicas = list(p.replicas) if p.replicas else []
            isrs = list(p.isr) if hasattr(p, 'isr') and p.isr else []

            # Watermark offsets
            tp = TopicPartition(topic, partition)
            try:
                lo, hi = self.consumer.get_watermark_offsets(tp)
            except Exception:
                lo, hi = 0, 0

            msg_count = max(0, hi - lo)

            return {
                "topic": topic,
                "partition": partition,
                "leader": leader,
                "replicas": replicas,
                "isrs": isrs,
                "low_watermark": lo,
                "high_watermark": hi,
                "message_count": msg_count,
                "status": "offline" if leader == -1 else (
                    "under-replicated" if len(isrs) < len(replicas) else "ok"
                ),
            }
        except KafkaException as e:
            return {"error": "KafkaError", "code": e.args[0].name(), "message": str(e)}

    def get_consumer_lag(
        self,
        group_filter: str = "",
        only_lagging: bool = False,
    ) -> list[dict[str, Any]]:
        """
        Метод 4: get_consumer_lag — отставание consumer-групп.
        """
        result = []

        # Получаем список групп через AdminClient
        try:
            groups_future = self.admin_client.list_consumer_groups(timeout=10.0)
            group_futures = groups_future.result()
            if not group_futures:
                return []
        except KafkaException as e:
            return [{"error": "Cannot list consumer groups", "detail": str(e)}]
        except Exception as e:
            return [{"error": "Cannot list consumer groups", "detail": str(e)}]

        for group_id in group_futures:
            if group_filter and group_filter not in group_id:
                continue

            try:
                # Получаем committed offsets для группы
                committed = self.admin_client.list_consumer_group_offsets(
                    group_id=group_id,
                    timeout=5.0,
                )
            except Exception:
                committed = {}

            # Вычисляем lag
            group_lag = 0
            partition_lags = []
            for tp_key, offset_meta in committed.items():
                tp = TopicPartition(tp_key.topic, tp_key.partition)
                committed_offset = offset_meta.offset if offset_meta.offset else 0
                try:
                    _, end_offset = self.consumer.get_watermark_offsets(tp)
                except Exception:
                    end_offset = 0
                lag = max(0, end_offset - committed_offset)
                group_lag += lag
                if not only_lagging or lag > 0:
                    partition_lags.append({
                        "topic": tp_key.topic,
                        "partition": tp_key.partition,
                        "committed_offset": committed_offset,
                        "end_offset": end_offset,
                        "lag": lag,
                    })

            result.append({
                "group_id": group_id,
                "total_lag": group_lag,
                "partition_lags": partition_lags,
            })

        return result

    def get_stuck_transactions(
        self,
        min_duration_sec: int = 60,
    ) -> list[dict[str, Any]]:
        """
        Метод 5: get_stuck_transactions — зависшие транзакции.
        """
        stuck = []
        now_ms = time.time() * 1000
        threshold_ms = min_duration_sec * 1000

        try:
            # List all transactions
            transactions = self.admin_client.list_transactions(timeout=5.0)
            for txn_id in transactions:
                try:
                    desc = self.admin_client.describe_transactions(
                        [txn_id], timeout=5.0
                    )
                    for tid, future in desc.items():
                        txn_info = future.result()
                        state = txn_info.state if hasattr(txn_info, 'state') else "unknown"
                        start_time = txn_info.start_time_ms if hasattr(txn_info, 'start_time_ms') else 0
                        duration = now_ms - start_time
                        if duration > threshold_ms:
                            stuck.append({
                                "transactional_id": tid,
                                "state": state,
                                "duration_sec": duration / 1000,
                                "producer_id": (
                                    txn_info.producer_id
                                    if hasattr(txn_info, 'producer_id')
                                    else None
                                ),
                            })
                except Exception:
                    continue
        except Exception:
            return [{"error": "Cannot list transactions", "note": "Transactions may not be enabled"}]

        return stuck

    def get_connectors_status(
        self,
        only_failed: bool = False,
    ) -> list[dict[str, Any]]:
        """
        Метод 6: get_connectors_status — статус коннекторов Kafka Connect.
        """
        result = []
        try:
            with httpx.Client(timeout=5.0) as client:
                resp = client.get(f"{self._connect_url}/connectors")
                if resp.status_code != 200:
                    return [{"error": f"Kafka Connect unavailable: {resp.status_code}"}]

                connector_names = resp.json()
                for name in connector_names:
                    status_resp = client.get(
                        f"{self._connect_url}/connectors/{name}/status"
                    )
                    if status_resp.status_code == 200:
                        status = status_resp.json()
                        connector_state = status.get("connector", {}).get("state", "unknown")
                        tasks = status.get("tasks", [])
                        tasks_status = []
                        has_failed = False
                        for task in tasks:
                            task_state = task.get("state", "unknown")
                            trace = task.get("trace", "")[:500]  # Limit stacktrace
                            tasks_status.append({
                                "id": task.get("id"),
                                "state": task_state,
                                "error": trace if trace else None,
                            })
                            if task_state == "FAILED":
                                has_failed = True

                        if only_failed and not has_failed:
                            continue

                        result.append({
                            "name": name,
                            "connector_state": connector_state,
                            "tasks": tasks_status,
                            "has_failed": has_failed,
                        })
        except httpx.ConnectError:
            return [{"error": f"Cannot connect to Kafka Connect at {self._connect_url}"}]
        except Exception as e:
            return [{"error": str(e)}]

        return result

    def get_recent_errors(
        self,
        lines: int = 30,
        source: str = "broker_log",
    ) -> list[dict[str, Any]]:
        """
        Метод 7: get_recent_errors — последние ошибки.
        """
        if source == "dlq":
            return self._get_dlq_errors(lines)
        return self._get_broker_log_errors(lines)

    def _get_broker_log_errors(self, lines: int) -> list[dict[str, Any]]:
        """Чтение ошибок из темы broker-errors или dlq-errors."""
        # Пробуем прочитать из темы broker-errors, затем из dlq-errors
        for error_topic in ["broker-errors", "dlq-errors", "errors"]:
            try:
                consumer = Consumer(self._config.kafka.to_kafka_config())
                consumer.subscribe([error_topic])
                messages = []
                for _ in range(min(lines, 50)):
                    msg = consumer.poll(timeout_ms=1000)
                    if msg is None or msg.error():
                        break
                    messages.append(self._message_to_dict(msg))
                consumer.close()
                if messages:
                    return messages
            except Exception:
                continue

        return [{
            "source": "broker_log",
            "note": "No error topic found (tried: broker-errors, dlq-errors, errors)",
            "suggestion": "Producers should write error records to a dedicated error topic",
        }]

    def _get_dlq_errors(self, lines: int) -> list[dict[str, Any]]:
        """Вариант Б: чтение DLQ-топика."""
        try:
            consumer = Consumer(self._config.kafka.to_kafka_config())
            consumer.subscribe(["dlq-errors"])
            messages = []
            for _ in range(min(lines, 50)):
                msg = consumer.poll(timeout=1.0)
                if msg is None or msg.error():
                    break
                messages.append(self._message_to_dict(msg))
            consumer.close()
            return messages
        except Exception as e:
            return [{"error": f"Cannot read DLQ: {e}"}]

    def tail_topic(
        self,
        topic: str,
        limit: int = 10,
        partition: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        """
        Метод 8: tail_topic — просмотр последних сообщений без сдвига оффсетов.
        """
        limit = min(limit, 20)  # Hard limit
        temp_group = f"mcp-tail-{uuid.uuid4().hex[:8]}"

        try:
            # Create a temporary consumer
            cfg = self._config.kafka.to_kafka_config()
            cfg.update({
                "group.id": temp_group,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            })
            temp_consumer = Consumer(cfg)

            # Get partition info
            md = self.admin_client.list_topics(timeout=5.0)
            if topic not in md.topics:
                return [{"error": f"Topic '{topic}' not found"}]

            partitions = list(md.topics[topic].partitions.keys())
            if partition is not None and partition in partitions:
                partitions = [partition]

            messages = []
            for pid in partitions:
                tp = TopicPartition(topic, pid)
                try:
                    lo, hi = temp_consumer.get_watermark_offsets(tp)
                except Exception:
                    continue

                # Start from max(low, high - limit)
                start_offset = max(lo, hi - limit)
                tp.offset = start_offset
                temp_consumer.assign([tp])

                # Read messages
                while len(messages) < limit:
                    msg = temp_consumer.poll(timeout=1.5)
                    if msg is None or msg.error():
                        break
                    if msg.offset() < start_offset:
                        continue
                    d = self._message_to_dict(msg)
                    # Truncate long values
                    if d.get("value") and len(d["value"]) > 1000:
                        d["value"] = d["value"][:1000] + "...[truncated]"
                    messages.append(d)

            temp_consumer.close()
            # Sort by timestamp
            messages.sort(key=lambda m: m.get("timestamp", 0), reverse=True)
            return messages[:limit]

        except KafkaException as e:
            return [{"error": "KafkaError", "code": e.args[0].name(), "message": str(e)}]

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _message_to_dict(msg: Message) -> dict[str, Any]:
        """Конвертировать confluent_kafka.Message в словарь."""
        ts_type, ts = msg.timestamp()
        ts_str = {0: "create_time", 1: "log_append_time"}.get(ts_type, "unknown")
        return {
            "topic": msg.topic(),
            "partition": msg.partition(),
            "offset": msg.offset(),
            "timestamp": ts,
            "timestamp_type": ts_str,
            "key": msg.key().decode("utf-8") if msg.key() else None,
            "value": msg.value().decode("utf-8") if msg.value() else None,
            "headers": dict(msg.headers()) if msg.headers() else None,
        }

    def close(self) -> None:
        """Освободить ресурсы."""
        if self._producer:
            self._producer.flush()
            self._producer = None
        if self._consumer:
            self._consumer.close()
            self._consumer = None
        logger.info("KafkaConnector resources released")
