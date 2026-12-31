#!/usr/bin/env bash
# PyArrow 17 for a master without internet: unpacks <bucket>/wheels/*.whl (cp311) and makes ~/pyarrow17/bin/python use them.
set -euo pipefail
B=${1:?gs:// bucket}; P=~/pyarrow17; rm -rf "$P"; mkdir -p "$P/bin" "$P/lib" "$P/whl"
gcloud storage cp -q "${B%/}/wheels/*.whl" "$P/whl/"
for w in "$P"/whl/*.whl; do python3 -m zipfile -e "$w" "$P/lib"; done
printf '#!/bin/sh\nPYTHONPATH=%s${PYTHONPATH:+:$PYTHONPATH} exec /usr/bin/python3 "$@"\n' "$P/lib" > "$P/bin/python"; chmod +x "$P/bin/python"
"$P/bin/python" -c 'import pyarrow, pyarrow.orc, pyarrow.parquet; print("pyarrow", pyarrow.__version__)'
