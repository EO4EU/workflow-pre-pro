from pathlib import Path
from datetime import datetime
from eo4eu_base_utils.typing import Self
from eo4eu_data_utils.stream import S3Driver
from eo4eu_comm_utils.comms import Dispatcher
from eo4eu_data_utils.metainfo import DSMetainfo

from .runners import CmdRunner
from .drivers import DSDriver, ScriptFetcher, InsituFetcher, InsituFetcherV2


def _parse_metainfo(
    metainfo_obj: list[dict],
    default_dataset_name: str,
    spec: str = "adam"
) -> DSMetainfo:
    result = DSMetainfo.parse(metainfo_obj, spec = spec)
    if result.info["extraInfo"]["datasetName"] == "unknown":
        result.info["extraInfo"]["datasetName"] = default_dataset_name

    return result


class Request:
    def __init__(self,
        cwdir: Path|str,
        dataset_name: str,
        metainfo: DSMetainfo,
        driver: DSDriver
    ):
        self.cwdir = Path(cwdir).absolute()
        self.dataset_name = dataset_name
        self.metainfo = metainfo
        self.driver = driver

    @classmethod
    def datasource(
        cls,
        request: str,
        metainfo: list[dict],
        idx: int,
        env_vars: dict[str,str],
        patch: Dispatcher
    ) -> Self:
        req_dir = Path.cwd().joinpath(f"{idx:03}")
        ds_meta = _parse_metainfo(metainfo, f"dataset-{req_dir.name}")
        driver = DSDriver(
            cwdir = req_dir,
            fetcher = ScriptFetcher(
                runner = CmdRunner(
                    patch = patch,
                    as_user = "user",
                    env = {
                        key: val for key, val in env_vars.items()
                        if val is not None
                    }
                ),
                script_text = request,
                patch = patch
            ),
            metainfo = ds_meta,
            patch = patch
        )

        return Request(
            cwdir = req_dir,
            dataset_name = ds_meta.name(),
            metainfo = ds_meta,
            driver = driver,
        )

    @classmethod
    def insitu(
        cls,
        request: str,
        metainfo: list[dict]|dict,
        s3_driver: S3Driver,
        patch: Dispatcher
    ) -> Self:
        if request in [None, "", "undefined"]:
            patch.local.info("Detected insitu V2 dataset")
            return cls.insitu_v2(metainfo, s3_driver, patch)
        else:
            patch.local.info("Detected insitu V1 dataset")
            return cls.insitu_v1(request, metainfo, s3_driver, patch)

    @classmethod
    def insitu_v1(
        cls,
        request: str,
        metainfo: list[dict],
        s3_driver: S3Driver,
        patch: Dispatcher
    ) -> Self:
        req_dir = "insitu"
        ds_meta = _parse_metainfo(metainfo, req_dir)
        driver = DSDriver(
            cwdir = Path.cwd().joinpath("insitu"),
            fetcher = InsituFetcher(
                s3_driver = s3_driver,
                path = request,
                patch = patch
            ),
            metainfo = ds_meta,
            patch = patch
        )

        return Request(
            cwdir = req_dir,
            dataset_name = ds_meta.name(),
            metainfo = ds_meta,
            driver = driver
        )

    @classmethod
    def insitu_v2(
        cls,
        metainfo: dict,
        s3_driver: S3Driver,
        patch: Dispatcher
    ) -> Self:
        req_dir = "insitu"
        ds_meta = _parse_metainfo(metainfo, req_dir, spec = "insitu")
        driver = DSDriver(
            cwdir = Path.cwd().joinpath("insitu"),
            fetcher = InsituFetcherV2(
                s3_driver = s3_driver,
                patch = patch,
                metainfo = ds_meta,
            ),
            metainfo = ds_meta,
            patch = patch
        )

        return Request(
            cwdir = req_dir,
            dataset_name = ds_meta.name(),
            metainfo = ds_meta,
            driver = driver
        )
