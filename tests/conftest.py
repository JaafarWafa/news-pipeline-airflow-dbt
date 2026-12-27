import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# Spark starts its own Python for test data: use the one that runs the tests.
os.environ["PYSPARK_PYTHON"] = sys.executable
