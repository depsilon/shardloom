# SPDX-License-Identifier: Apache-2.0
"""Compare sealed runner revisions without rewriting any raw program identities."""

from posixpath import normpath

PREFIX = "benchmarks/traditional_analytics/query_surface/overall_workload/"
# Only input admission, registration, unscored diagnostic validation and replay changed.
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
COLUMNAR = {
    "worker.py": "3b3ab4d6379111f64bc4e72b66228cb1ebc98d8538b6f7594be7d23e1af0b549",
    "run.py": "f39c924dc052ca76911e9ca5850453181edbe6c0c03285f3d6b4c669519c4464",
    "score.py": "351f938fd48269eea2bddec30ecf3d5162194a252212bf0433291b484a2f62d7",
    "inputs.py": "86cc2a053ab87af4e376b0ce82c943c0ddb6006f6945b1bda94a510690745ced",
    "../format_inputs.py": "58d0d304e54e52151b373d8fbecf9a9a996142b89359a1375ca98e2338bd67f1"
}


# The only change from the original columnar set to the 5C set is the
# addition of computation schemas and validate_computation in evidence.py.
# The isolated worker does not import that module. Keep the two raw hashes
# distinct and reject the new hash combined with either older registration.
_EVIDENCE = "../evidence.py"
_PREVIOUS = "bc0216b9d4bcfb88742d719cb0712b69927d4726d5567824918aa47eafcca36f"
_COMPUTATION_V3 = "386033295dfc6d6038a79d6f9b81b30bd3abeded0110dce10ac734f55af3a6b1"


def reviewed_versions(*, columnar_only=False):
    versions = (COLUMNAR,) if columnar_only else (ORIGINAL, MULTI_INPUT, COLUMNAR)
    sets = [{**version, _EVIDENCE: _PREVIOUS} for version in versions]
    sets.append({**COLUMNAR, _EVIDENCE: _COMPUTATION_V3})
    return [{normpath(PREFIX + k): v for k, v in version.items()} for version in sets]


def same_measurement(left, right, *, columnar_only=False):
    if left == right:
        return True
    if left.keys() != right.keys() or "programs" not in left:
        return False
    if any(left[k] != right[k] for k in left if k != "programs"):
        return False
    a, b = left["programs"], right["programs"]
    reviewed = reviewed_versions(columnar_only=columnar_only)
    changed = set().union(*reviewed)
    if ({k: v for k, v in a.items() if k not in changed}
            != {k: v for k, v in b.items() if k not in changed}):
        return False
    # Never admit a mixture of individually recognized files.
    return all({k: v for k, v in programs.items() if k in changed} in reviewed for programs in (a, b))
