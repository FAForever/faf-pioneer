#!/usr/bin/env bash
# Inside the network lab container (see run.sh): copies the checkout, runs the lab tests, and leaves the run
# directories and the test log in /out.
set -euo pipefail

rsync -a --exclude /.git --exclude /it/.runs --exclude /it/.netlab --exclude /it/logs --exclude /logs \
    --exclude '/game_*' /src/ /work/
cd /work

if [ "$#" -eq 0 ]; then
    set -- -run '^TestLab'
fi
mkdir -p /out/runs
set +e
go test -tags 'integration netlab' -count=1 -timeout 120m -v ./it/ "$@" 2>&1 | tee /out/go-test.log
status=${PIPESTATUS[0]}
set -e
grep -h ' RESULT ' /out/go-test.log | sed 's/^ *//' > /out/results.txt || true
echo "Run directories: $(basename /out)/runs, measured numbers: results.txt (on the host: it/.netlab/ by default)"
exit "$status"
