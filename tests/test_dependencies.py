import tomllib
from pathlib import Path

from packaging.requirements import Requirement


def test_mcmc_io_dependencies_are_base_requirements():
    project = tomllib.loads(
        Path(__file__).parents[1].joinpath("pyproject.toml").read_text(encoding="utf-8")
    )
    dependencies = {
        Requirement(dependency).name
        for dependency in project["project"]["dependencies"]
    }

    assert {"netcdf4", "pyarrow", "xarray"} <= dependencies
