import os
import sys

import pytest
from pyspark.sql import SparkSession

RAIZ_PIPELINE = os.path.join(os.path.dirname(__file__), "..", "pipelines", "projeto-erp-dti-medalhao")
sys.path.insert(0, os.path.abspath(RAIZ_PIPELINE))


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.getOrCreate()
