import glob
import shutil
from pathlib import Path

INPUT_DIR = "/mnt/inputs/Sentinel-2 L2A: Band 2 (10m)"
OUTPUT_DIR = "adamapiresult"

Path.cwd().joinpath(OUTPUT_DIR).mkdir(exist_ok = True, parents = True)

for item in glob.iglob(f"{INPUT_DIR}/*"):
    print(f"downloading {item}")
    shutil.copy(item, OUTPUT_DIR)
