import sys
import json
import logging
from pprint import pprint
from pathlib import Path

sys.path.insert(0, "../..")
from pre_pro.execution import PreProcessorExecution

data_dir = Path("data")
logging.basicConfig(level = logging.INFO)


def test_uc6_single_product():
    pp_exec = PreProcessorExecution(
        producer = None,
        ap = None,
        config = None,
        namespace = "this",
        s3_bucket_name = "also this",
    )

    metainfo_obj = json.loads(data_dir.joinpath("uc6_single_product.json").read_text())
    pp_exec.setProductFilePath(
        metainfo_obj,
        "ADAM",
        "ERA5_LAND_2M_TEMPERATURE_20240109220000.tif",
        "source/ERA5 Land: 2m temperature (hourly)/ERA5_LAND_2M_TEMPERATURE_20240109220000.tif"
    )
    keys = {"metadata", "features", "baseHash", "completeHash", "filepath", "ProductID", "ProductDate"}
    assert len(keys) == len(keys.intersection(set(metainfo_obj[0])))
