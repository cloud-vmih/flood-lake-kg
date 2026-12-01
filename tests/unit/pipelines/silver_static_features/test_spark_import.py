"""Spark drivers do not install the specialized Rasterio/GeoPandas worker stack."""

import subprocess
import sys


def test_spark_job_import_does_not_require_geospatial_worker_dependencies():
    code = '''
import sys
for name in ("geopandas", "rasterio", "pyproj"):
    sys.modules[name] = None
import flashflood_data.pipelines.silver_static_features.spark_job
'''
    subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)
