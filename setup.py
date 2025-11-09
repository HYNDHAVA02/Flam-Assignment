from setuptools import setup, find_packages

with open("requirements.txt") as f:
    requirements = f.read().splitlines()

setup(
    name="queuectl",
    version="0.1.0",
    description="A production-grade job queue system built on AWS infrastructure",
    packages=find_packages(),
    install_requires=requirements,
    entry_points={
        "console_scripts": [
            "queuectl=queuectl.cli.main:cli",
        ],
    },
    python_requires=">=3.9",
)
