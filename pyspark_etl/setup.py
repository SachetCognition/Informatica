"""
Setup script for PySpark ETL package.
"""

from setuptools import find_packages, setup

with open("requirements.txt") as f:
    requirements = f.read().splitlines()

setup(
    name="pyspark_etl",
    version="1.0.0",
    description="PySpark ETL Framework for Informatica PowerCenter Migration",
    author="ETL Migration Team",
    packages=find_packages(),
    python_requires=">=3.9",
    install_requires=requirements,
    entry_points={
        "console_scripts": [
            "comptime-etl=pyspark_etl.jobs.comptime_job:run_comptime_job",
        ],
    },
)
