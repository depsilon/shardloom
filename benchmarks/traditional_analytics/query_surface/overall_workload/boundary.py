# SPDX-License-Identifier: Apache-2.0
"""Compare sealed runner revisions without rewriting any raw program identities."""

PREFIX = "benchmarks/traditional_analytics/query_surface/overall_workload/"
# Only input admission, registration, post-clock proof capture and replay changed.
# The clock in arrow_comparison/worker.py and all other hashes must still match.
ORIGINAL = {
    "run.py": "47002080132f23d40f6742750da6b23b7348b6c81a6a40bce37d108ebc8de843",
    "worker.py": "2a5e475951d7db058a765227d3ad5a51aec1ad3b80b581d2bf511bc61e671577",
    "score.py": "c2dcbaf9175c391406405324465dd8305d02da7b4e586e5c5751a436c8fcf5b6",
}
MULTI_INPUT = {
    "run.py": "6db9585da10df377b7f8e693bb6f49b463c5c7a61c0f2f708259106ea441a9d5",
    "worker.py": "2cec42e44b3b3cbef83dbbc2a1146e0fa4d225058a64c8c609bcbfdee1b21405",
    "score.py": "1c6f3662eb4912802f13671f95dc9abb95fb61eae352cf1c526b3b658764a775",
    "vortex_inputs.py": "e7726d5923377b4b10152f144d3b639436a4942ef36e59fa951e4bc5bea88d31",
}


def same_measurement(left, right):
    if left == right:
        return True
    if left.keys() != right.keys() or "programs" not in left:
        return False
    if any(left[k] != right[k] for k in left if k != "programs"):
        return False
    a, b = left["programs"], right["programs"]
    changed = {PREFIX + key for key in MULTI_INPUT}
    before, after = ({PREFIX + k: v for k, v in version.items()} for version in (ORIGINAL, MULTI_INPUT))
    if ({k: v for k, v in a.items() if k not in changed}
            != {k: v for k, v in b.items() if k not in changed}):
        return False
    versions = [{k: v for k, v in programs.items() if k in changed} for programs in (a, b)]
    return versions == [before, after] or versions == [after, before]
