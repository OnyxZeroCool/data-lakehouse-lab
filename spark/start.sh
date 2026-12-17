#!/bin/bash
set -eu
# The template has no secrets. S3A takes the credentials from the environment.
python - <<'PY'
from pathlib import Path
import os
text = Path("/templates/spark-defaults.conf").read_text()
for key in ("S3_ENDPOINT", "WAREHOUSE_BUCKET"):
    text = text.replace("{{" + key + "}}", os.environ[key])
dest = Path("/opt/spark/conf/spark-defaults.conf")
draft = dest.with_suffix(".tmp")
draft.write_text(text)
draft.replace(dest)
PY
start-master.sh -p 7077
start-worker.sh spark://spark-iceberg:7077
start-history-server.sh
start-thriftserver.sh --driver-java-options "-Dderby.system.home=/tmp/derby"
cd /home/iceberg/notebooks/notebooks
exec jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --IdentityProvider.token='' --ServerApp.root_dir="$PWD"
