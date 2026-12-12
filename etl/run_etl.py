import os
import subprocess
import sys
from pathlib import Path

STEPS = [
    "etl/reset_platform.py",
    "etl/bronze_load.py",
    "etl/silver_load.py",
    "etl/gold_load.py",
]


def main() -> None:
    for step in STEPS:
        subprocess.run([sys.executable, step], check=True)


if __name__ == "__main__":

    root_directory = Path.cwd().parent if Path.cwd().name == "etl" else Path.cwd()
    os.chdir(root_directory)

    main()
