"""Export a Wayline run-quality/v1 snapshot from a local server, without worker calls."""
import argparse
from collections import Counter
import hashlib
import http.client
import json
import re
import sys
from urllib.parse import urlsplit

LIMIT = 10 * 1024 * 1024


def reader(server):
    url = urlsplit(server)
    if (url.scheme != 'http' or url.hostname not in ('127.0.0.1', '::1', 'localhost')
            or url.username is not None or url.path not in ('', '/') or url.query or url.fragment):
        raise ValueError('Expected a local HTTP server')

    def read(path):
        client = http.client.HTTPConnection(url.hostname, url.port or 80, timeout=5)
        try:
            client.request('GET', path)
            response = client.getresponse()
            body = response.read(LIMIT + 1)
            if response.status != 200 or len(body) > LIMIT:
                raise ValueError('Missing or oversized response')
            return body
        finally:
            client.close()

    return read


def check_artifacts(pid, required, records, read, issues, paths, references):
    stored = set()
    for item in records:
        identifier = item['id']
        if item['project_id'] != pid or not re.fullmatch(r'artifact_[a-zA-Z0-9_-]+', identifier):
            raise ValueError('Invalid artifact identity')
        data = read('/artifacts/' + identifier + '/download')
        if len(data) != item['size'] or hashlib.sha256(data).hexdigest() != item['sha256']:
            issues['artifact_integrity'] += 1
            continue
        name = item['path']
        stored.add(name)
        paths.add(name)
        if name.endswith('.md'):
            references.update(re.findall(r'`((?:inputs|outputs)/[^`\s]+)`', data.decode('utf-8')))
        if name.split('/')[-1] == 'evidence-manifest.json':
            # Treat input names as declarations only. Never open a path from an artifact.
            paths.update(row['path'] for row in json.loads(data)['input_files'])
    issues['missing_required_artifact'] += len({row['path'] for row in required} - stored)


def inspect(run_id, read):
    def get(path):
        return json.loads(read(path))

    if not re.fullmatch(r'(?:workflow|proj)_[0-9]+', run_id):
        raise ValueError('Invalid run ID')
    issues = Counter()
    if run_id.startswith('workflow_'):
        data = get('/workflows/' + run_id)
        run = data['workflow']
        projects = [s['project_id'] for s in data['stages'] if s['project_id']]
        if any(s['status'] not in ('completed', 'not_applicable') for s in data['stages']):
            issues['unfinished_stages'] += 1
    else:
        projects = [run_id]
        run = get('/projects/' + run_id)['project']
    if run['id'] != run_id or not projects:
        raise ValueError('Missing run')
    paths, references = set(), set()
    for pid in projects:
        if not re.fullmatch(r'proj_[0-9]+', pid):
            raise ValueError('Invalid project ID')
        detail = get('/projects/' + pid)
        if detail['project']['id'] != pid or (pid != run_id and detail['project']['workflow_id'] != run_id):
            raise ValueError('Project mismatch')
        check_artifacts(pid, detail['required_artifacts'], get('/projects/' + pid + '/artifacts'),
                        read, issues, paths, references)
        offset = 0
        while True:
            page = get(f'/usage/attempts?project_id={pid}&limit=100&offset={offset}')
            if page['total'] == 0:
                issues['no_attempt_records'] += 1
            for item in page['items']:
                if item['project_id'] != pid:
                    raise ValueError('Attempt mismatch')
                if 'pi_assistant_blocked' in item['notes']:
                    issues['pi_assistant_blocked'] += 1
                elif {'pi_error_zero_usage', 'pi_assistant_error'}.intersection(item['notes']):
                    issues['pi_assistant_error'] += 1
                elif item['status'] != 'success':
                    issues['unsuccessful_attempt'] += 1
                if item['coverage'] != 'reported':
                    issues['incomplete_usage'] += 1
            if page['next_offset'] is None:
                break
            if page['next_offset'] <= offset or page['next_offset'] >= 100000:
                raise ValueError('Invalid pagination')
            offset = page['next_offset']
    for ref in references - paths:
        if not ref.endswith('...') and not (ref.endswith('/') and any(path.startswith(ref) for path in paths)):
            issues['advisory_unresolved_reference'] += 1
    execution = {'active': 'running', 'completed': 'completed', 'stopped': 'blocked'}.get(run['status'], 'unknown')
    if execution == 'running':
        suspended = {pid for dispatcher in get('/runtime')['dispatchers'] if dispatcher['online']
                     for pid in dispatcher.get('suspended_projects', [])}
        if suspended.intersection(projects):
            issues['dispatch_suspended'] += 1
            execution = 'blocked'
    return {'schema': 'run-quality/v1', 'engine': 'wayline', 'runId': run_id, 'execution': execution,
            'outcome': 'inconclusive' if execution in ('completed', 'blocked') else 'unknown',
            'readiness': 'needs_review' if execution == 'completed' or any(issues.values()) else 'unreviewed',
            'issues': [f'{code}:{count}' for code, count in sorted(issues.items()) if count],
            'humanMinutes': None}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server', required=True)
    parser.add_argument('--run-id', required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(inspect(args.run_id, reader(args.server))))
    except (OSError, ValueError, TypeError, KeyError, http.client.HTTPException):
        sys.exit('Quality export failed: verify the local run ID, API and artifact records.')
