import json
import shutil
import logging
import traceback
import subprocess
from pathlib import Path
from datetime import datetime
from eo4eu_base_utils.unify import overlay
from eo4eu_data_utils.config import Config
from eo4eu_base_utils.typing import List, Any
from eo4eu_comm_utils.kafka import KafkaProducer
from eo4eu_comm_utils.comms import Dispatcher, MonitoringComm
from eo4eu_data_utils.stream import Stream, Data, PathSpec, S3Driver

from .requests import Request
from .dispatcher import Metric, get_dispatcher


logger = logging.getLogger("app.logger")


# FIXME: This is BAD!! We need to get proper metainfo so this can
# be deleted
def _eumetsat_hotfix(request: Request, input: Data):
    if request.dataset_name.startswith("dataset-"):
        if all([
            pathspec.path.name.startswith("HDF5_LSASAF")
            for pathspec in input
        ]):
            request.dataset_name = "FWI (FRM)"
            request.metainfo.info["datasetName"] = request.dataset_name
        elif all([
            pathspec.path.name.startswith("METOP_AVHRR")
            for pathspec in input
        ]):
            request.dataset_name = "NDVI"
            request.metainfo.info["datasetName"] = request.dataset_name

    return request


class _NotificationCallback:
    def __init__(self, desc: str, patch: Dispatcher):
        self._desc = desc
        self._patch = patch

    def __call__(self, input: Data, passed: List[Any], failed: List[Any], item: Any):
        # the total number of items to be mapped
        _, total = input.warn_stats()

        message = f"{self._desc}: {len(passed)}/{total}"
        if len(failed) > 0:
            message = f"{message} Succeeded, {len(failed)}/{total} Failed"

        self._patch.info(message, overwrite = True)


class PreProcessorExecution:
    def __init__(
        self,
        producer: KafkaProducer,
        config: Config,
    ):
        self.producer = producer
        self.patch = get_dispatcher(
            producer = producer,
            namespace = config.eo4eu.namespace,
            logger = logger,
            wfe_node_id = config.eo4eu.wfe_node_id,
            topics = config.topics,
        )
        self.config = config
        self.s3_out_driver = S3Driver(
            config = config.boto.to_dict(),
            bucket = config.s3.out_bucket
        )
        self.s3_insitu_driver = S3Driver(
            config = config.boto.to_dict(),
            bucket = config.s3.insitu_bucket
        )
        self.s3_log_driver = S3Driver(
            config = config.boto.to_dict(),
            bucket = config.s3.log_bucket
        )
        # We set this to False whenever we hit a critical error
        self._send_output_message = True

        self._chmod_mounts()

    @classmethod
    def from_config(cls, config: Config):
        producer = KafkaProducer(config.topics.output, config.kafka_producer.to_dict())
        return PreProcessorExecution(
            producer = producer,
            config = config,
        )

    def _metainfo_from_pathspec(self, pathspec: PathSpec) -> dict:
        result = {}
        if "meta" in pathspec.meta:
            result = pathspec.meta["meta"].copy()

        if "id" not in result:
            result["id"] = str(pathspec.name)

        result["ProductID"] = result["id"]
        result["filepath"] = str(pathspec.path)

        date = "unknown"
        try:
            raw_date = result["metadata"]["Date"][0]["values"][0]
            try:  # Try and format it properly, otherwise add it as-is
                date = (
                    datetime.strptime(raw_date, "%m/%d/%Y %H:%M:%S")
                    .strftime("%Y-%m-%dT%H:%M:%SZ")
                )
            except Exception as e:
                self.patch.local.debug(f"Failed to format date for {pathspec}: {e}")
                date = raw_date
        except Exception as e:
            self.patch.local.debug(f"Failed to find date for {pathspec}: {e}")

        result["ProductDate"] = date

        return result

    def _execute_request(self, request: Request) -> dict:
        paths = Stream().ls(request.driver).exec()  # This is where the downloading happens
        patched_request = _eumetsat_hotfix(request, paths)

        result = (Stream()
            .raw(paths.passed)
            .upload(
                self.s3_out_driver,
                self.config.s3.out_dir.joinpath(patched_request.dataset_name)
            )
            .warn("Failed to upload {}/{} files")
            .map(self._metainfo_from_pathspec)  # convert paths to metainfo objects
            .exec()
        )
        try:
            shutil.rmtree(patched_request.cwdir)
        except Exception:
            pass

        if result.len() <= 0:
            raise ValueError("Failed to execute request")

        return patched_request.metainfo.with_products(result.passed).to_obj()

    def _notify(self, data: Data) -> Data:
        passed, failed = data.stats()

        if failed <= 0:
            self.patch.local.info("Pre-Processor finished successfully")
            self.patch.monitor.success("Data Source finished successfully")
        else:
            self._send_output_message = False
            if passed <= 0:
                self.patch.local.critical("Could not fetch any datasets")
                self.patch.monitor.critical("Could not fetch any datasets")
            else:
                # No usecase is going to work with partial data, send CRITICAL
                total = passed + failed
                self.patch.local.critical(f"Could not fetch {failed}/{total} datasets")
                self.patch.monitor.critical(f"Could not fetch {failed}/{total} datasets")

        return data

    def _parse_requests(
        self,
        source_reqs: list[str],
        source_meta: list[list[dict]],
        insitu_reqs: str|None,
        insitu_meta: list[dict]|dict,
    ) -> list[Request]:
        # pad metainfo list to match request list; if some request
        # has no metainfo, it will be filled automatically later
        req_meta_diff = len(source_reqs) - len(source_meta)
        if req_meta_diff > 0:
            source_meta.extend([[] for _ in range(req_meta_diff)])

        result = []
        for idx, (req, meta) in enumerate(zip(source_reqs, source_meta)):
            result.append(Request.datasource(req, meta, idx, self.config.env_vars, self.patch.local))

        # New insitu format does not have a requests field
        if (insitu_reqs is not None) or ("products" in insitu_meta and len(insitu_meta["products"]) > 0):
            result.append(Request.insitu(insitu_reqs, insitu_meta, self.s3_insitu_driver, self.patch.local))
        return result

    def _chmod_mounts(self):
        for mount_dir in ["/configmaps", "/secrets"]:
            self.patch.local.info(f"Masking \"{mount_dir}\" from user scripts")
            try:
                subprocess.run(["chmod", "-R", "550", mount_dir], check = True)
            except Exception as e:
                self.patch.local.warning(f"Failed to mask \"{mount_dir}\": {e}")

    def __call__(self, msg: str):
        self.patch.local.info("Pre-Processor started")
        self.patch.monitor.start("Data Source started")
        self.patch.prom.send(Metric.START, value = 1)

        in_message = {}
        try:
            in_message = json.loads(msg)
        except Exception as e:
            self.patch.local.warning(f"Failed to parse input message: {e}")
            # currently the input message is unnecessary, so it doesn't matter
            # if it's wrong

        self.config.logging.dir.mkdir(parents = True, exist_ok = True)

        metainfo_list = []
        try:
            requests =  self._parse_requests(
                source_reqs = self.config.source.reqs,
                source_meta = self.config.source.meta,
                insitu_reqs = self.config.insitu.reqs,
                insitu_meta = self.config.insitu.meta,
            )

            if len(requests) > 0:
                ds_result = (Stream()
                    .raw(requests)
                    .do(self.patch.all_logs.infof("Fetching datasets..."))
                    .map(
                        self._execute_request,
                        err_callback = lambda req, e: self.patch.local.warning(
                            f"Failed to fetch dataset \"{req.dataset_name}\": {e}"
                        ),
                        post_callback = _NotificationCallback("Fetching datasets", self.patch.all_logs)
                    )
                    .apply(self._notify)
                    .exec()
                )
                metainfo_list = ds_result.passed

                try:
                    self.s3_out_driver.upload_bytes(
                        key = "metainfo.json",
                        data = bytes(json.dumps(metainfo_list), "utf-8")
                    )
                except Exception as e:
                    self.patch.local.warning(f"Failed to upload metainfo file: {e}")
            else:
                self.patch.all_logs.critical("Got no datasets to fetch")
                # No datasets, so there's no point in continuing the workflow
                self._send_output_message = False
        except Exception as e:
            self.patch.local.critical(f"Unexpected error: {e}")
            self.patch.monitor.critical("Internal error", verbose_description = traceback.format_exc())
            self._send_output_message = False
        finally:
            # TODO: This doesn't need to be in the finally clause, because
            # an unhandled exception is a CRITICAL error. Should clean this
            # code up
            if self._send_output_message:
                self.producer.send_message(
                    key = "post_processor",
                    msg = json.dumps({
                        "previous_component_end": "True",
                        "S3_bucket_desc": {
                            "folder": str(self.config.s3.out_dir),
                            "filename": "",
                        },
                        "dataset_meta_info": {"meta_information": metainfo_list},
                    }),
                    topic = self.config.topics.output
                )

            self.patch.local.info("Cleaning up...")
            try:
                subprocess.run(
                    ["sudo", "-u", "user", "rm", "-rf", "/home/user/*"],
                    check = True
                )
            except Exception as e:
                self.patch.local.warning(f"Failed to cleanup user directory: {e}")

            self.patch.local.info("Uploading log files...")
            (Stream()
                .ls(src = self.config.logging.dir)
                .rename()
                .upload(
                    self.s3_log_driver,
                    f"{self.config.eo4eu.environment}/{self.config.eo4eu.namespace}"
                )
                .warn("Failed to upload {}/{} log files")
                .exec()
            )
