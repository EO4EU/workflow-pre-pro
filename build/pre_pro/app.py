import os
import tomllib
import logging
import logging.config
from pathlib import Path
from importlib.metadata import version
from eo4eu_comm_utils.kafka import KafkaProducer, KafkaConsumer
from eo4eu_comm_utils.format import get_dual_logging_config

from .execution import PreProcessorExecution
from .config import config_builder, init_config_builder


logger = logging.getLogger("app.logger")
logger.setLevel(logging.INFO)
logging.basicConfig()


def _get_lib_ver(lib_name: str) -> str:
    try:
        toml_path = Path("/build").joinpath(lib_name, "pyproject.toml")
        if toml_path.is_file():
            return tomllib.load(toml_path.open("rb"))["project"]["version"]
        else:
            return version(lib_name)
    except Exception as e:
        return f"[unknown: {e}]"


def run():
    init_config = None
    try:
        init_config = init_config_builder.use_env().build()
        init_config.logging.dir.mkdir(parents = True, exist_ok = True)
    except Exception as e:
        logger.critical(str(e))
        return

    logging.config.dictConfig(
        get_dual_logging_config(**init_config.logging.kwargs.to_dict())
    )
    logger.setLevel(init_config.logging.level)
    logger.info(f"Configuring Pre-Processor:  version {init_config.version} - {init_config.environ}")
    logger.info(f"Built with eo4eu-base-utils version {_get_lib_ver('eo4eu-base-utils')}")
    logger.info(f"           eo4eu-comm-utils version {_get_lib_ver('eo4eu-comm-utils')}")
    logger.info(f"           eo4eu-data-utils version {_get_lib_ver('eo4eu-data-utils')}")
    logger.info(f"            confluent-kafka version {_get_lib_ver('confluent-kafka')}")
    logger.info(f"                    adamapi version {_get_lib_ver('eo4eu-adamapi')}")
    logger.info(f"                     ddsapi version {_get_lib_ver('eo4eu-ddsapi')}")
    logger.info(f"                      boto3 version {_get_lib_ver('boto3')}")

    config = None
    try:
        config = config_builder.use_files().use_env().build()
    except Exception as e:
        logger.critical(str(e))
        return

    for key, val in config.env_vars.items():
        if val is None:
            logger.info(f"Ignoring environment variable {key}")
        else:
            logger.info(f"Setting environment variable {key}")
            # os.environ[key] = val

    try:
        logger.info(f"InTopic:     {config.topics.input}")
        logger.info(f"OutTopic:    {config.topics.output}")
        logger.info(f"KafkaServer: {config.kafka_producer['bootstrap.servers']}")

        consumer = KafkaConsumer(
            [config.topics.input],
            config.kafka_consumer.to_dict(),
            PreProcessorExecution.from_config(config),
        )
        logger.info("Waiting for kafka message...")
        consumer.consume()
    except Exception as e:
        logger.critical(f"Unexpected error: {e}")


if __name__ == "__main__":
    run()
