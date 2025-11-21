import time
from logging import Logger
from enum import Enum
from eo4eu_comm_utils.kafka import KafkaProducer
from eo4eu_comm_utils.comms import (
    LogLevel,
    Dispatcher,
    LogComm,
    TopicComm,
    # DummyComm,
    MonitoringComm,
)
from eo4eu_comm_utils.comms.prometheus import (
    Gauge,
    PrometheusComm,
)


class Metric(Enum):
    START = 0
    PING = 1


def _add_metrics(patch: Dispatcher, *args, **kwargs):
    patch.get_comm("prom").send(Metric.PING, value = time.time())


def get_dispatcher(
    producer: KafkaProducer,
    namespace: str,
    logger: Logger,
    wfe_node_id: str,
    topics: dict[str,str|None]
) -> Dispatcher:

    result = Dispatcher(
        comms = dict(
            local = LogComm(logger = logger),
            monitor = MonitoringComm(
                producer = producer,
                component_name = wfe_node_id,
                workflow_name = namespace,
            ),
            prom = PrometheusComm({
                Metric.START: Gauge(
                    "workflow_step_started",
                    "1 if the component has received the kafka message to begin, 0 otherwise",
                    ["workflow_name", "node_id"],
                ).labels(namespace, wfe_node_id),
                Metric.PING: Gauge(
                    "workflow_last_activity_timestamp",
                    "UNIX timestamp of the last time this component did something of note",
                    ["workflow_name", "node_id"],
                ).labels(namespace, wfe_node_id),
            }),
        ),
        groups = {
            "all_logs": ["local", "monitor"],
        },
        callback = _add_metrics
    )

    # Making sure start is set to 0 at initialization time
    result.prom.send(Metric.START, value = 0)

    # for topic_name, topic in topics.items():
    #     if topic is None:
    #         continue

    #     result.add_comm(
    #         name = topic_name,
    #         comm = TopicComm(
    #             producer = producer,
    #             topic = topic,
    #             key = "eo4eu-pre-pro",
    #         )
    #     )

    return result
