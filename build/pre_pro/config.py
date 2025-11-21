import os
import json
import logging
import requests
from pathlib import Path
from base64 import b64decode
from eo4eu_data_utils.config import ConfigBuilder, Try
from eo4eu_data_utils.config.config import ConfigError


def _load_reqs(input: str):
    if len(input) <= 0:
        raise ValueError("Request must not be empty")

    return [
        b64decode(b64_script).decode("utf-8-sig").replace("\ufeff", "")
        for b64_script in json.loads(b64decode(input).decode("utf-8-sig"))
    ]


def _load_b64_json(input: str):
    return json.loads(b64decode(input).decode("utf-8"))


def _fix_meta_dimensions(meta_obj: list) -> list[list[dict]]:
    if len(meta_obj) == 0 or isinstance(meta_obj[0], list):
        return meta_obj

    # otherwise, try and fix broken metainfo
    result = [[]]
    for obj in meta_obj:
        result[-1].append(obj)
        if "extraInfo" in obj:
            result.append([])

    if len(result[-1]) == 0:
        result.pop(-1)

    return result


# Remove malformed products; we need AT LEAST a product id to find the file
def _fix_meta_products(metainfo: list[list[dict]]) -> list[list[dict]]:
    return [
        [
            item for item in dataset
            if any([
                "id" in item,
                "ProductID" in item,
                "extraInfo" in item,
            ])
        ]
        for dataset in metainfo
    ]


def _load_meta(input: str) -> list[list[dict]]:
    if len(input) <= 1:
        raise ValueError("Metainfo must not be empty")

    return _fix_meta_products(_fix_meta_dimensions(_load_b64_json(input)))


def _load_sentinelhub_token(client_id: str, client_secret: str) -> str:
    response = requests.post(
         url = "https://services.sentinel-hub.com/auth/realms/main/protocol/openid-connect/token",
         headers = {
             "content-type": "application/x-www-form-urlencoded"
         },
         data = {
             "grant_type": "client_credentials",
             "client_id": client_id,
             "client_secret": client_secret,
         },
    )
    if response.status_code != 200:
        raise ConfigError(f"Failed to get sentinelhub token: "
                          f"http status code {response.status_code}")
    return response.json()["access_token"]


config_builder = ConfigBuilder(
    boto = {
        "region_name":           Try.cfgmap("s3-access", "region_name"),
        "endpoint_url":          Try.cfgmap("s3-access", "endpoint_url"),
        "aws_access_key_id":     Try.secret("s3-access-scr", "aws_access_key_id"),
        "aws_secret_access_key": Try.secret("s3-access-scr", "aws_secret_access_key"),
    },
    cloud = {
        "endpoint_url":          Try.cfgmap("s3-access", "endpoint_url"),
        "aws_access_key_id":     Try.secret("s3-access-scr", "aws_access_key_id"),
        "aws_secret_access_key": Try.secret("s3-access-scr", "aws_secret_access_key"),
    },
    kafka_producer = {
        "bootstrap.servers": Try.cfgmap("kafka", "internal_bootstrap_servers"),
        "client.id":         Try.cfgmap("eo4eu", "namespace").format("eo4eu-pre-pro-{}"),
        "api.version.fallback.ms": 0,
    },
    kafka_consumer = {
        "bootstrap.servers": Try.cfgmap("kafka", "internal_bootstrap_servers"),
        "client.id":         Try.cfgmap("eo4eu", "namespace").format("eo4eu-pre-pro-{}"),
        "group.id":          Try.cfgmap("eo4eu", "namespace").format("eo4eu-pre-pro-{}"),
        "auto.offset.reset": "earliest",
        "max.poll.interval.ms": 3600000,  # 1 hour, for big downloads such as in UC6
    },
    eo4eu = {
        "namespace":   Try.cfgmap("eo4eu", "namespace"),
        "environment": Try.option("app", "environ").default("unknown"),
        "wfe_node_id": Try.cfgmap("eo4eu", "PRE_PRO"),
    },
    source = {
        "reqs": Try.cfgmap("eo4eu", "datasource_requests").apply(_load_reqs).default([]),
        "meta": Try.cfgmap("eo4eu", "metadata").apply(_load_meta).default([]),
    },
    insitu = {
        "reqs": Try.cfgmap("eo4eu", "inSituData")
                   .apply(lambda s: s.strip())
                   .validate(lambda req: "undefined" not in req and len(req) > 0)
                   .default(None),
        "meta": Try.parent("insitu", "reqs")
                   .apply(lambda reqs: reqs is None)
                   .ifelse(Try.cfgmap("eo4eu", "inSituMeta").apply(_load_b64_json)
                              .default({"metadata": {"Title": "INSITU"}, "products": []}),
                           Try.cfgmap("eo4eu", "inSituMeta").apply(_load_meta)
                              .default([{"extraInfo": {"datasetName": "INSITU"}}]))
    },
    topics = {
        "input":  Try.cfgmap("eo4eu", "pre_processor_in"),
        "output": Try.cfgmap("eo4eu", "PRE_PRO").format("{}_out").into_cfgmap("eo4eu")
    },
    s3 = {
        "insitu_bucket": "eo4eu-insitu",
        "out_bucket":    Try.cfgmap("eo4eu", "s3-bucket-name"),
        "out_dir":       Path("source"),
        "log_bucket":   "component-logs",
    },
    env_vars = {
        "PWD":                      Try.option("pwd").default(None),
        "PATH":                     Try.option("path").default(None),
        "LANG":                     Try.option("lang").default(None),
        "HOSTNAME":                 Try.option("hostname").default(None),
        "ACCESS_TOKEN":             Try.create(_load_sentinelhub_token,
                                               Try.cfgmap("datasources", "credsSentinelhubClientID"),
                                               Try.cfgmap("datasources", "credsSentinelhubClientSecret"))
                                       .warn()
                                       .default(None),
        "EUMETSAT_FTP_USER":        Try.secret("eumetsat-scr", "eumetsat_sftp_user").default(None),
        "EUMETSAT_FTP_PASS":        Try.secret("eumetsat-scr", "eumetsat_sftp_pass").default(None),
        "EUMETSAT_FTP_USER_DAILY":  Try.secret("eumetsat-scr", "eumetsat_sftp_user_daily").default(None),
        "EUMETSAT_FTP_PASS_DAILY":  Try.secret("eumetsat-scr", "eumetsat_sftp_pass_daily").default(None),
        "EUMETSAT_SFTP_USER":       Try.parent("env_vars", "EUMETSAT_FTP_USER"),
        "EUMETSAT_SFTP_PASS":       Try.parent("env_vars", "EUMETSAT_FTP_PASS"),
        "EUMETSAT_SFTP_USER_DAILY": Try.parent("env_vars", "EUMETSAT_FTP_USER_DAILY"),
        "EUMETSAT_SFTP_PASS_DAILY": Try.parent("env_vars", "EUMETSAT_FTP_PASS_DAILY"),
        "ADAM_ENDPOINT_URL":        Try.cfgmap("datasources", "credsADAMUrl").default(None),
        "ADAM_API_KEY":             Try.cfgmap("datasources", "credsADAMKey").default(None),
        "CDSAPI_URL":               Try.cfgmap("datasources", "credsCDSUrl").default(None),
        "CDSAPI_KEY":               Try.cfgmap("datasources", "credsCDSKey").default(None),
        "DDSAPI_URL":               Try.cfgmap("datasources", "credsDDSUrl").default(None),
        "DDSAPI_KEY":               Try.cfgmap("datasources", "credsDDSKey").default(None),
        "ADS_URL":                  Try.cfgmap("datasources", "credsADSUrl").default(None),
        "ADS_KEY":                  Try.cfgmap("datasources", "credsADSKey").default(None),
        "DESTINY_USER_EMAIL":       Try.cfgmap("datasources", "credsDestinEEmail").default(None),
        "DESTINY_API_KEY":          Try.cfgmap("datasources", "credsDestinEKey").default(None),
        "S3_REGION_NAME":           Try.parent("boto", "region_name").default(None),
        "S3_ENDPOINT_URL":          Try.parent("boto", "endpoint_url").default(None),
        "AWS_ACCESS_KEY_ID":        Try.parent("boto", "aws_access_key_id").default(None),
        "AWS_SECRET_ACCESS_KEY":    Try.parent("boto", "aws_secret_access_key").default(None),
    },
    logging = {
        "dir":  Try.option("log_dir").default(Path("logs").absolute()),
    },
)

init_config_builder = ConfigBuilder(
    logging = {
        "dir":  Try.option("log_dir").default(Path("logs").absolute()),
        "kwargs": {
            "log_file":  Try.option("log_file").default(Path("logs/pre_pro.log").absolute()),
            "verbosity": Try.option("debug").to_bool().default(False).ifelse(2, 0),
            "level":     Try.option("level_str").default("INFO"),
        },
        "level":     Try.option("level").to_int().default(logging.INFO),
    },
    version = Try.option("app", "version").default("unknown"),
    environ = Try.option("app", "environ").default("unknown"),
)
