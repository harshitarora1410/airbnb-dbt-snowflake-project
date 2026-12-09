
import subprocess
import sys
from pathlib import Path

# Locate directories
DBT_PROJECT = Path(__file__).resolve().parents[1]

# Locate dbt executable
DBT_EXECUTABLE = Path(sys.executable).parent / "dbt.exe"


def run_dbt_commands():

    commands = ["debug", "compile", "run"]

    for command in commands:

        print(f"\nStarting dbt {command}...")

        subprocess.run(
            [str(DBT_EXECUTABLE), command],
            cwd=DBT_PROJECT,
            check=True
        )

        print(f"dbt {command} completed successfully!")


if __name__ == "__main__":
    run_dbt_commands()
