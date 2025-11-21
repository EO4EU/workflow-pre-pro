import os
import json
from pathlib import Path
from base64 import b64encode
from eo4eu_meta_utils.test import (
    Recipe,
    TestConfig,
)


def _make_pre_pro_recipe(
    name: str,
    ds_reqs: str,
    ds_meta: str,
    in_reqs: str,
    in_meta: str,
):
    pre_pro_in = f"pre_pro_in-{name}"
    pre_pro_out = f"pre_pro_out-{name}"

    default_msg = {
        "previous_component_end": "True",
        "S3_bucket_desc":         {"folder": "source"},
        "els":                    {"els_desc": None},
        "dataset_meta_info":      {"meta_information": None},
        "code":                   "0",
    }

    return Recipe(
        name = name,
        image = "registry.apps.eo4eu.eu/eo4eu/eo4eu-provision-handler/pre-pro:debug",
        configs = {
            "configmaps/kafka/internal_bootstrap_servers":         "kafka:29092",
            "configmaps/eo4eu/namespace":                          name,
            "configmaps/eo4eu/s3-bucket-name":                     f"test_pre_pro-{name}",
            "configmaps/eo4eu/pre_processor_in":                   pre_pro_in,
            "configmaps/eo4eu/PRE_PRO":                            "PRE_PRO",
            "configmaps/eo4eu/PRE_PRO_out":                        pre_pro_out,
            "configmaps/eo4eu/datasource_requests":                ds_reqs,
            "configmaps/eo4eu/metadata":                           ds_meta,
            "configmaps/eo4eu/inSituData":                         in_reqs,
            "configmaps/eo4eu/inSituMeta":                         in_meta,
            "configmaps/datasources/credsADAMKey":                 os.environ["ADAM_KEY"],
            "configmaps/datasources/credsADAMUrl":                 os.environ["ADAM_URL"],
            "configmaps/datasources/credsADSKey":                  os.environ["ADS_KEY"],
            "configmaps/datasources/credsADSUrl":                  os.environ["ADS_URL"],
            "configmaps/datasources/credsCDSKey":                  os.environ["CDS_KEY"],
            "configmaps/datasources/credsCDSUrl":                  os.environ["CDS_URL"],
            "configmaps/datasources/credsDDSKey":                  os.environ["DDS_KEY"],
            "configmaps/datasources/credsDDSUrl":                  os.environ["DDS_URL"],
            "configmaps/datasources/credsSentinelhubClientID":     os.environ["SENTINELHUB_CLIENT_ID"],
            "configmaps/datasources/credsSentinelhubClientSecret": os.environ["SENTINELHUB_CLIENT_SECRET"],
        },
        secrets = {
            "configmaps/s3-access/region_name":              "s3_region_name",
            "configmaps/s3-access/endpoint_url":             "s3_endpoint_url",
            "secrets/s3-access-scr/aws_access_key_id":       "aws_access_key_id",
            "secrets/s3-access-scr/aws_secret_access_key":   "aws_secret_access_key",
            "secrets/eumetsat-scr/eumetsat_sftp_user":       "eumetsat_ftp_user",
            "secrets/eumetsat-scr/eumetsat_sftp_pass":       "eumetsat_ftp_pass",
            "secrets/eumetsat-scr/eumetsat_sftp_user_daily": "eumetsat_ftp_user_daily",
            "secrets/eumetsat-scr/eumetsat_sftp_pass_daily": "eumetsat_ftp_pass_daily",
        },
        env = {
            "HOSTNAME": f"pre_pro-{name}"
        },
        inputs = {
            pre_pro_in: {
                "previous_component_end": "True",
                "S3_bucket_desc": {"folder": "source"},
                "els": {"els_desc": "to be inserted later"},
                "dataset_meta_info": {"meta_information": []},
                "code": "0",
            }
        },
        outputs = {pre_pro_out: None},
        volumes = [
            f"{str(Path.cwd().joinpath('data'))}:/mnt/inputs",
        ],
        environment = [
            "DEBUG=true",
        ]
    )


reqs_dir = Path.cwd().joinpath("reqs")

CONFIG = TestConfig(
    working_dir = "",
    recipes = [
        # _make_pre_pro_recipe(
        #     name = "base",
        #     ds_reqs = b64encode(bytes(
        #         json.dumps([
        #             str(b64encode(reqs_dir.joinpath("ds_reqs", f"req_{i}.py").read_bytes()).decode("utf-8"))
        #             for i in range(3) if i < 1
        #         ]),
        #         "utf-8"
        #     )).decode("utf-8"),
        #     ds_meta = b64encode(reqs_dir.joinpath("ds_meta.json").read_bytes()).decode("utf-8"),
        #     in_reqs = reqs_dir.joinpath("in_reqs_uc7.txt").read_text(),
        #     in_meta = reqs_dir.joinpath("in_meta.txt").read_text(),
        # ),
        _make_pre_pro_recipe(
            name = "insituV2",
            ds_reqs = "",
            ds_meta = "",
            in_reqs = "",
            in_meta = b64encode(reqs_dir.joinpath("in_meta_v2.json").read_bytes()).decode("utf-8"),
        ),
        # _make_pre_pro_recipe(
        #     name = "sftp",
        #     ds_reqs = b64encode(bytes(
        #         json.dumps([
        #             str(b64encode(reqs_dir.joinpath("ds_reqs", "sftp_0.py").read_bytes()).decode("utf-8"))
        #         ]),
        #         "utf-8"
        #     )).decode("utf-8"),
        #     ds_meta = "",
        #     in_reqs = reqs_dir.joinpath("in_reqs_uc7.txt").read_text(),
        #     in_meta = reqs_dir.joinpath("in_meta.txt").read_text(),
        # ),
        # _make_pre_pro_recipe(
        #     name = "attack",
        #     ds_reqs = b64encode(bytes(
        #         json.dumps([
        #             str(b64encode(reqs_dir.joinpath("ds_reqs", f"mal_{i}.py").read_bytes()).decode("utf-8"))
        #             for i in range(2)
        #         ]),
        #         "utf-8"
        #     )).decode("utf-8"),
        #     ds_meta = b64encode(b"[{\"extraInfo\": {\"datasetName\": \"evil\"}}]").decode("utf-8"),
        #     in_reqs = "",
        #     in_meta = "",
        # ),
        # _make_pre_pro_recipe(
        #     name = "base",
        #     ds_reqs = b64encode(bytes(
        #         json.dumps([
        #             str(b64encode(bytes(
        #                 reqs_dir.joinpath("ds_reqs", f"uc5_{i}.py")
        #                         .read_text()
        #                         .replace("@@@", os.environ["ADAM_API_KEY"])
        #                         .replace("###", dataset_id),
        #                 "utf-8"
        #             )).decode("utf-8"))
        #             for i, dataset_id in enumerate(json.loads(os.environ["ADAM_UC5_DS"]))
        #             if i < 1
        #         ]),
        #         "utf-8"
        #     )).decode("utf-8"),
        #     ds_meta = b64encode(reqs_dir.joinpath("ds_meta_uc5.json").read_bytes()).decode("utf-8"),
        #     in_reqs = reqs_dir.joinpath("in_reqs.txt").read_text(),
        #     in_meta = reqs_dir.joinpath("in_meta.txt").read_text(),
        # ),
    ],
    secrets = {
        name.lower(): {"environment": name}
        for name in [
            # "ADAM_KEY",
            # "ADAM_URL",
            # "ADS_KEY",
            # "ADS_URL",
            # "CDS_KEY",
            # "CDS_URL",
            # "DDS_KEY",
            # "DDS_URL",
            "S3_REGION_NAME",
            "S3_ENDPOINT_URL",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "EUMETSAT_FTP_USER",
            "EUMETSAT_FTP_PASS",
            "EUMETSAT_FTP_USER_DAILY",
            "EUMETSAT_FTP_PASS_DAILY",
        ]
    },
)
