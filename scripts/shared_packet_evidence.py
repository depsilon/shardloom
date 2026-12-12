# SPDX-License-Identifier: Apache-2.0
"""Bounded reads and predecessor checks for the linked key and numeric packets."""

from native_workflow_protocol import strict_json
from parquet_demand_completion_replay import need
from query_surface.replay import MAX_ARCHIVE, MAX_FILE, object_files, sha


class PacketEvidence:
    def __init__(self, files, manifest, previous_sha):
        self.files = files
        self.root = manifest['original_evidence_root']
        self.paths = manifest['path_map']
        self.chunked = manifest.get('chunked_files', {})
        self.external = {(item['path'], item['sha256'], item['bytes'])
                         for item in manifest['external_artifacts']}
        # Keep the size and identity checks up front. Only decompress and
        # recursively verify history once the candidate's own checks pass.
        self.previous_manifest = strict_json(files['previous/manifest.json'])
        self.previous_archive = self.raw(manifest['previous_archive_path'])
        need(sha(self.previous_archive) == previous_sha, 'previous accepted packet changed')

    def raw(self, path):
        if path not in self.chunked:
            name = self.paths.get(path)
            need(name in self.files, 'missing linked evidence: ' + path)
            return self.files[name]
        record = self.chunked[path]
        need(type(record['bytes']) is int and 0 <= record['bytes'] <= MAX_ARCHIVE,
             'chunked evidence exceeds bound')
        parts = record['parts']
        need(0 < len(parts) <= MAX_ARCHIVE // MAX_FILE
             and len({part['name'] for part in parts}) == len(parts), 'invalid evidence chunks')
        chunks = []
        for part in parts:
            need(part['name'] in self.files, 'missing evidence chunk')
            data = self.files[part['name']]
            need(len(data) == part['bytes'] and 0 < len(data) <= MAX_FILE
                 and sha(data) == part['sha256'], 'evidence chunk changed')
            chunks.append(data)
        need(sum(map(len, chunks)) == record['bytes'], 'chunked evidence size changed')
        data = b''.join(chunks)
        need(sha(data) == record['sha256'], 'chunked evidence digest changed')
        return data

    def local(self, name):
        return strict_json(self.raw(self.root + '/' + name))

    def check_frozen(self, items):
        for item in items:
            path = item['path']
            size = item['generation']['bytes']
            if path in self.paths or path in self.chunked:
                data = self.raw(path)
                need(sha(data) == item['sha256'] and len(data) == size,
                     'frozen source or evidence changed: ' + path)
            else:
                need((path, item['sha256'], size) in self.external,
                     'unrepresented frozen payload: ' + path)

    def verify_history(self, verify_previous, frozen, runtime):
        """Rebuild the previous result from its archive on every acceptance."""
        prior_files = object_files(self.previous_manifest, self.previous_archive)
        previous = verify_previous(prior_files, self.previous_manifest)
        paths = self.previous_manifest['path_map']
        for name in ('baseline_inputs', 'baseline_observations'):
            path = frozen[name]['path']
            original = next((value for value in paths if value.casefold() == path.casefold()), None)
            need(original is not None and self.raw(path) == prior_files[paths[original]],
                 'previous accepted observation changed')
        need(all(runtime['files'][name]['sha256'] != previous['runtime_files'][name]['sha256']
                 for name in runtime['files']), 'candidate reused baseline products')
        return previous
