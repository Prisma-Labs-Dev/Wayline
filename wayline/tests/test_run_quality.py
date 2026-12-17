import hashlib
import json
from pathlib import Path
import runpy

import pytest

module = runpy.run_path(str(Path(__file__).parents[2] / 'scripts' / 'run-quality.py'))


def test_export_flags_old_pi_errors_artifact_hashes_and_references():
    data = b'Check `inputs/absent.txt` and `outputs/file.md`'
    item = dict(id='artifact_1', project_id='proj_001', path='outputs/file.md',
                size=len(data), sha256=hashlib.sha256(data).hexdigest())
    responses = {
        '/projects/proj_001': dict(project=dict(id='proj_001', status='completed'),
                                   required_artifacts=[dict(path='outputs/file.md')]),
        '/projects/proj_001/artifacts': [item],
        '/usage/attempts?project_id=proj_001&limit=100&offset=0': dict(total=1, next_offset=None, items=[
            dict(status='success', project_id='proj_001', coverage='unreported', notes=['pi_error_zero_usage'])]),
    }

    def read(path):
        return data if path == '/artifacts/artifact_1/download' else json.dumps(responses[path]).encode()

    result = module['inspect']('proj_001', read)
    assert result['readiness'] == 'needs_review'
    assert result['issues'] == ['advisory_unresolved_reference:1', 'incomplete_usage:1', 'pi_assistant_error:1']
    item['sha256'] = '0' * 64
    result = module['inspect']('proj_001', read)
    assert {'artifact_integrity:1', 'missing_required_artifact:1'} <= set(result['issues'])
    with pytest.raises(ValueError):
        module['reader']('https://outside.invalid')


def test_suspended_dispatcher_reports_blocked_instead_of_running():
    responses = {
        '/projects/proj_001': dict(project=dict(id='proj_001', status='active'), required_artifacts=[]),
        '/projects/proj_001/artifacts': [],
        '/usage/attempts?project_id=proj_001&limit=100&offset=0': dict(total=0, next_offset=None, items=[]),
        '/runtime': dict(dispatchers=[dict(online=True, suspended_projects=['proj_001'])]),
    }
    result = module['inspect']('proj_001', lambda path: json.dumps(responses[path]).encode())
    assert result['execution'] == 'blocked'
    assert 'dispatch_suspended:1' in result['issues']
