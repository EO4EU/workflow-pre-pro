import os
import time
import logging
import subprocess
from pathlib import Path
from datetime import datetime
from abc import ABC, abstractmethod
from eo4eu_base_utils import if_none
from eo4eu_comm_utils.comms import Dispatcher
from eo4eu_base_utils.typing import List, Any
from eo4eu_data_utils.metainfo import DSMetainfo
from eo4eu_data_utils.helpers import format_list
from eo4eu_data_utils.stream import Stream, Lister, Data, PathSpec, S3Driver

from .runners import CmdRunner


def _try_find_path(cwdir: Path, path: Path) -> Path:
    if not isinstance(path, Path):
        path = Path(path)

    for item in cwdir.rglob("*"):
        if item.name == path.name:
            return item

    return path


def _is_in(input, list_of_items) -> bool:
    for item in list_of_items:
        if input == item:
            return True
    return False


class DSFetcher(ABC):
    @abstractmethod
    def fetch(self, cwdir: Path) -> List[Path]:
        return []


class DSDriver(Lister):
    def __init__(
        self,
        cwdir: Path|str,
        fetcher: DSFetcher,
        metainfo: DSMetainfo,
        patch: Dispatcher
    ):
        self._cwdir = cwdir
        self._fetcher = fetcher
        self._metainfo = metainfo
        self._paths = None
        self._patch = patch

    def ls(self, src: Path) -> List[PathSpec]:
        if self._paths is not None:
            return self._paths

        try:
            paths = self._fetcher.fetch(self._cwdir)
            if len(paths) == 0:
                return []

            result = (Stream()
                .raw([
                    PathSpec(name = path, path = path, meta = {})
                    for path in paths
                ])
                .rename(method = "trim_root")
                .unpack(self._cwdir.joinpath("unpack"))
                .warn("Failed to unpack {}/{} files.")
                .rename(method = "trim_root")
                .rename(method = "remove_duplicates")
                .fill_metainfo(self._metainfo)
                .warn("Failed to get {}/{} files.")
                .exec()
            )

            return result.passed
        except Exception as e:
            self._patch.warning(
                f"Unexpected error while fetching dataset: {e}"
            )
            return []


class ScriptFetcher(DSFetcher):
    def __init__(
        self,
        runner: CmdRunner,
        script_text: str,
        patch: Dispatcher,
        max_attempts: int = 10,
        backoff_secs: float = 5.0,
    ):
        self._runner = runner
        self._script_text = script_text
        self._max_attempts = max_attempts
        self._backoff_secs = backoff_secs
        self._patch = patch

    def fetch(self, cwdir: Path) -> List[Path]:
        new_cwdir = Path("/home/user").joinpath(cwdir.name)

        self._patch.info(f"Creating download directory \"{new_cwdir}\"...")
        try:
            self._runner.run("mkdir", "-p", new_cwdir)
            self._runner.cd(new_cwdir)
        except Exception as e:
            self._patch.warning(f"Failed to create download directory: {e}")
            return []

        result = []
        previous_paths = list(new_cwdir.rglob("*"))
        for i in range(self._max_attempts):
            self._patch.info(
                f"Executing download script (attempt {i + 1}/{self._max_attempts})..."
            )
            try:
                # -u flag for unbuffered mode: We want the stdout to be
                # captured by our logging in real time
                self._runner.run("python3", "-uc", self._script_text),

                self._patch.info("Successfully executed script.")
                result = [
                    path for path in new_cwdir.rglob("*")
                    if path.is_file() and (not _is_in(path, previous_paths))
                ]

                self._patch.info(format_list(f"Downloaded files: ", result))
                break
            except Exception as e:
                self._patch.warning(f"Failed to execute download script: {e}")
            time.sleep(self._backoff_secs)

        self._patch.info("Fixing filesystem permissions...")
        try:
            self._runner.run("chmod", "-R", "777", new_cwdir)
        except Exception as e:
            self._patch.warning(f"Failed to fix permissions: {e}")

        return result


class InsituFetcher(DSFetcher):
    def __init__(
        self,
        s3_driver: S3Driver,
        path: Path|str,
        patch: Dispatcher,
    ):
        self._s3_driver = s3_driver
        self._path = path
        self._patch = patch

    def fetch(self, cwdir: Path) -> List[Path]:
        try:
            result = (Stream()
                .raw([PathSpec(name = self._path, path = self._path, meta = {})])
                .download(self._s3_driver, cwdir)
                .exec()
            )
            return [pathspec.path for pathspec in result.passed]
        except Exception as e:
            self._patch.warning(f"Failed to fetch insitu data: {e}")

        return []


class InsituFetcherV2(DSFetcher):
    def __init__(
        self,
        s3_driver: S3Driver,
        patch: Dispatcher,
        metainfo: DSMetainfo,
    ):
        self._s3_driver = s3_driver
        self._patch = patch
        self._metainfo = metainfo

    def fetch_product(self, cwdir: Path, product_id: str, product: Any) -> List[Path]:
        if "metadata" not in product:
            self._patch.local.warning(
                f"Product \"{product_id}\" does not have a \"metadata\" field, ignoring..."
            )
            return []

        metadata = product["metadata"]
        if "DownloadUrl" not in metadata:
            self._patch.local.warning(
                f"Product \"{product_id}\" does not have a \"metadata.DownloadUrl\" field, ignoring..."
            )
            return []

        url = metadata["DownloadUrl"][0]
        if not url.startswith("eo4eu://"):
            self._patch.local.warning(
                f"Product \"{product_id}\" does not have a URL of the form \"eo4eu://\" field, ignoring..."
            )
            return []

        url = url[len("eo4eu://"):]
        if "/" not in url:
            self._patch.local.warning(
                f"Product \"{product_id}\" URL specifies a bucket (\"{url}\"), ignoring..."
            )
            return []

        bucket, path = url.split("/", 1)
        s3_driver = self._s3_driver.cb(bucket)
        result = (Stream()
            .raw([PathSpec(name = Path(path), path = Path(path), meta = metadata)])
            .download(s3_driver, cwdir)
            .exec()
        )
        return [pathspec.path for pathspec in result.passed]

    def fetch(self, cwdir: Path) -> List[Path]:
        result = []
        for idx, product in enumerate(self._metainfo.products):
            product_id = f"{idx}"
            if "id" in product:
                ids = product["id"]
                if isinstance(ids, list) and len(ids) > 0:
                    product_id = ids[0]
                elif isinstance(ids, str):
                    product_id = ids

            try:
                paths = self.fetch_product(cwdir, product_id, product)
                result.extend(paths)
            except Exception as e:
                self._patch.local.warning(f"Failed to fetch insitu product \"{product_id}\": {e}")

        return result
