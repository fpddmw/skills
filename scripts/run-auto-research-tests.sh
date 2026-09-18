#!/bin/sh

set -eu

[ "${CI_CLEAN_CONTAINER:-}" = "1" ]
[ -f /.dockerenv ]
[ "$(id -u)" -ne 0 ]
[ "${HOME:-}" = "/home/node" ]
[ ! -e "$HOME/.agents" ]
if command -v tiangong-ai >/dev/null 2>&1; then
    echo "global tiangong-ai must not exist in the clean test image" >&2
    exit 1
fi

# Run every suite even during RED, including the complete paper discovery.
result=0
run() { "$@" || result=1; }

run sh scripts/test-clean-container-entrypoint.sh
run node --test scripts/tests/*.test.mjs
run node tiangong-auto-research/scripts/test-research-cli.mjs
run node tiangong-auto-research/scripts/test-routing-contract.mjs
run node tiangong-auto-research/scripts/test-research-policy-pack.mjs
run node tiangong-auto-research/scripts/test-evidence-exhaustion-contract.mjs
run sh tiangong-auto-research/scripts/test-agent-wrapper-posix.sh
run node --test tsinghua-graduate-thesis/scripts/tests/*.test.mjs
run python3 -m unittest discover -s academic-paper-download/scripts/tests -v
run python3 -m unittest discover -s document-granular-decompose/scripts/tests -v
run python3 -m unittest discover -s tiangong-kb-ingest/scripts/tests -v
run bash tiangong-kb-sci-search/scripts/test-sci-search.sh
run bash tiangong-kb-report-search/scripts/test-report-search.sh
run bash tiangong-kb-patent-search/scripts/test-patent-search.sh
exit "$result"
