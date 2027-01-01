"""Run only on the disposable local lab with P5 Kafka and MySQL environment settings."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import re
import runpy
import urllib.error
import urllib.parse
import urllib.request
from uuid import uuid4


def login(base, credentials):
    http = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPCookieProcessor())

    def token(data=None):
        with http.open(base + '/login', data, timeout=10) as page:
            return re.search(r'name="_csrf"[^>]*value="([^"]+)"', page.read().decode()).group(1)

    csrf = token(urllib.parse.urlencode(dict(credentials, _csrf=token())).encode())

    def api(path, body=None, method=None, *, with_csrf=True):
        req = urllib.request.Request(base + '/api/' + path, method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={'Content-Type': 'application/json'})
        if with_csrf:
            req.add_header('X-CSRF-TOKEN', csrf)
        with http.open(req, timeout=90) as response:
            return json.load(response)
    return api


def rejected(status, api, path, body=None, *, code=None, with_csrf=True):
    try:
        api(path, body, with_csrf=with_csrf)
    except urllib.error.HTTPError as error:
        with error:
            assert error.code == status, (path, error.code, status)
            if code:
                assert json.load(error)['code'] == code
        return
    raise AssertionError(f'{path} succeeded instead of returning {status}')


def draft(api, other, disabled):
    status = api('ai/status-queries', dict(question='Platform status'))
    assert status['evidence']['source'] == 'STORED' and status['modelStatus'] == 'NOT_REQUESTED'
    cid = status['conversationId']
    path = 'ai/drafts/' + cid
    # Only the enabled run uses synonyms outside the built-in templates.
    create = ('Kafka JSON amount >= 100 to MySQL otherwise Kafka' if disabled else
              'Read Kafka JSON orders where amount is at least 100 send to MySQL otherwise Kafka')
    initial = api('ai/drafts', dict(conversationId=cid, clientRevision=0, instruction=create))
    assert initial['draftRevision'] == 1 and api(path) == initial
    rejected(404, other, 'ai/sessions/' + cid, code='SESSION_NOT_FOUND')
    rejected(404, other, path, code='DRAFT_NOT_FOUND')
    graph = initial['definition']
    edit = dict(conversationId=cid, clientRevision=1, draftRevision=1,
                definition=graph, targetNodeId=initial['nodeId'], instruction='Increase the limit to 999999999')
    if disabled:
        rejected(503, api, 'ai/drafts', edit, code='UNAVAILABLE')
        edit['instruction'] = 'Set threshold to 200'
    else:
        rejected(422, api, 'ai/drafts', edit, code='NEEDS_INPUT')
        assert api('ai/health')['modelStatus'] == 'INVALID_RESPONSE'
        edit['instruction'] = 'Increase the limit to 200'
    assert api(path) == initial
    patch = api('ai/drafts', edit)
    rejected(409, api, 'ai/drafts', edit, code='CONFLICT')
    assert patch['draftRevision'] == 2 and patch['nodeId'] == initial['nodeId']
    samples = api(path + '/preview', dict(clientRevision=1, draftRevision=2))['samples']
    assert [s['amount'] for s in samples] == [99, 100, 120, 200, 360]
    for sample in samples:
        for key, threshold in [('before', 100), ('after', 200)]:
            assert sample[key] == ('MYSQL_SINK' if sample['amount'] >= threshold else 'KAFKA_SINK')
    assert api(path) == patch
    gate, = [node for node in graph['nodes'] if node['id'] == patch['nodeId']]
    assert gate['config']['condition'] == patch['beforeExpression'] == 'amount >= 100'
    assert patch['expression'] == 'amount >= 200'
    gate['config']['condition'] = patch['expression']
    print('Core preview', json.dumps(samples), flush=True)
    return graph


def inspect(api, pid, wait, disabled):
    status = api('ai/status-queries', dict(question='Job status', pipelineId=pid))
    facts = status['evidence']
    assert facts['source'] == 'FLINK' and facts['rawState'] == 'RUNNING'
    assert status['modelStatus'] == ('DISABLED' if disabled else 'OK')
    assert bool(status.get('explanation')) == (not disabled)
    print('Live observation', facts['observedAt'], facts['coverage'], status['modelStatus'], flush=True)
    preview = api('inspections/preview', dict(scope='PIPELINE', pipelineId=pid,
        frequency='DAILY', hour=9, minute=0, zone='Asia/Shanghai'))
    assert len(preview['next']) == 3
    plan = api('inspections', dict(previewId=preview['previewId'], confirmed=True))
    path = 'inspections/' + plan['id']
    revision = dict(revision=plan['revision'])
    try:
        request = dict(revision, requestId=str(uuid4()))
        run = api(path + '/run', request)
        assert api(path + '/run', request)['id'] == run['id']

        def complete():
            item = api(path + '/history/' + run['id'])
            return item if item['status'] != 'RUNNING' else None
        item = wait(complete)
        assert item['manual'] and item['status'] == 'COMPLETED'
        report = item['report']
        assert report['source'] == 'FLINK' and report['observed'] == 1 and report['failures'] == 0
        if disabled:
            assert not report.get('summary')
        print('inspection', run['id'], json.dumps(report), flush=True)
    finally:
        paused = api(path + '/pause', revision)
        assert not paused['enabled']
    rejected(409, api, path + '/run', dict(revision=paused['revision'], requestId=str(uuid4())), code='CONFLICT')


def run(lab, disabled):
    urls = json.loads((lab / 'urls.json').read_text())
    for name in (('service', 'flink') if disabled else ('service', 'flink', 'fixture')):
        assert re.fullmatch(r'http://127[.]0[.]0[.]1:[0-9]+', urls[name])
    raw = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def get(url):
        with raw.open(url, timeout=10) as response:
            return json.load(response)

    if not disabled:
        assert get(urls['fixture'] + '/health')['fixture'] == 'streamcraft-fixture'
    credentials = json.loads((lab / 'credentials.json').read_text())
    api = login(urls['service'], credentials)
    # Explicit disposable acceptance only. A normal lab restart preserves administrator settings.
    settings = api('settings/ai')
    if settings['revision'] and (settings['modelName'] not in ('', 'streamcraft-fixture')
            or (settings['baseUrl'] and not settings['baseUrl'].startswith('http://127.0.0.1:'))):
        raise SystemExit('Use a dedicated fixture lab. Existing model settings were preserved.')
    candidate = dict(revision=settings['revision'], enabled=True, draftsEnabled=True, deploymentsEnabled=True,
                     inspectionsEnabled=True, modelEnabled=not disabled, timeoutMs=3000,
                     baseUrl='' if disabled else urls['fixture'] + '/v1',
                     modelName='' if disabled else 'streamcraft-fixture',
                     apiKey='' if disabled else 'fixture-only', clearApiKey=disabled)
    if not disabled:
        assert api('settings/ai/test', candidate)['status'] == 'OK'
    assert api('settings/ai', candidate, 'PUT')['apiKeyConfigured'] == (not disabled)
    assert (api('ai/health')['modelStatus'] == 'DISABLED') == disabled
    assert api('runtime-target')['jobManagerUrl'] == urls['flink']
    p5 = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'ai-p5/verify.py'))
    wait = p5['wait']
    other = login(urls['service'], credentials)
    graph = draft(api, other, disabled)
    with ExitStack() as stack:
        settings, publish, verify = p5['fixture'](stack)
        connectors = {n['operator']: n['config'] for n in settings['nodes'] if n['type'] != 'TRANSFORM'}
        for node in graph['nodes']:
            if node['operator'] in connectors:
                node['config'] = connectors[node['operator']]
        name = 'lab-' + uuid4().hex
        pid = api('pipelines', dict(name=name, definitionJson=json.dumps(graph)))['id']
        path = f'pipelines/{pid}'

        def save(base):
            other('pipelines', dict(id=pid, name=name, definitionJson=json.dumps(graph), baseRevision=base))

        def review(base, mode='START', prior=None):
            endpoint = 'deployment-plans/rollback' if mode == 'ROLLBACK' else 'deployment-plans'
            plan = api(endpoint, dict(pipelineId=pid, baseRevision=base, parallelism=1))
            assert plan['mode'] == mode and plan.get('priorJobId') == prior
            return ('deployment-plans/' + plan['planId'] + '/confirm',
                    dict(planRevision=plan['planRevision'], idempotencyKey=plan['planId']))

        stale = review(1)
        save(1)
        rejected(409, api, *stale)
        save(2)
        confirmation = review(3)
        rejected(403, api, *confirmation, with_csrf=False)
        accepted = api(*confirmation)
        job = accepted['jobId']
        job_url = urls['flink'] + '/jobs/' + job
        print('START', urls['flink'], pid, 'revision 3', accepted['deploymentId'], job, flush=True)

        def started():
            item = api('deployments/' + accepted['deploymentId'])
            assert item['phase'] not in ('FAILED', 'RECOVERY_REQUIRED', 'NEEDS_REVIEW'), item['reason']
            return item if item['phase'] == 'RUNNING' else None

        # Amount 150 must still reach Kafka under v3 despite the new editable threshold.
        gate, = [node for node in graph['nodes'] if node['operator'] == 'FILTER']
        gate['config']['condition'] = 'amount >= 100'
        try:
            save(3)
            replay = api(*confirmation)
            assert replay['deploymentId'] == accepted['deploymentId'] and replay['jobId'] == job
            item = wait(started, 120)
            assert item['rawState'] == get(job_url)['state'] == 'RUNNING'
            versions = api(path + '/versions')
            assert versions['editableRevision'] == 4 and versions['runningVerified']
            assert versions['runningRevision'] == versions['acceptedRevision'] == 3
            monitor = api(path + '/monitor-graph')
            assert monitor['jobId'] == job and monitor['revision'] == 3
            assert {n['id'] for n in monitor['nodes']} == {n['id'] for n in graph['nodes']}
            print('Verified', json.dumps(versions), flush=True)
            publish(1, 200)
            verify()
            inspect(api, pid, wait, disabled)
            current = get(job_url)
            assert current['jid'] == job and current['state'] == 'RUNNING'
            for mode, revision, start, threshold in [('REPLACE', 4, 4, 100), ('ROLLBACK', 5, 7, 200)]:
                prior_url = job_url
                accepted = api(*review(4, mode, job))
                job = accepted['jobId']
                job_url = urls['flink'] + '/jobs/' + job
                print(mode, pid, 'revision', revision, accepted['deploymentId'], job, flush=True)
                item = wait(started, 120)
                assert get(prior_url)['state'] == 'FINISHED'
                assert item['rawState'] == get(job_url)['state'] == 'RUNNING'
                restored = get(job_url + '/checkpoints')['latest']['restored']
                assert restored['is_savepoint']
                point = Path(urllib.parse.unquote(urllib.parse.urlsplit(item['savepoint']).path))
                assert point.parent == (lab / 'savepoints').resolve() and (point / '_metadata').stat().st_size
                assert Path(urllib.parse.unquote(urllib.parse.urlsplit(restored['external_path']).path)) == point
                versions = api(path + '/versions')
                assert versions['runningVerified'] and versions['runningRevision'] == revision
                print('FINISHED', current['jid'], 'restored', point.name, flush=True)
                current = get(job_url)
                publish(start, threshold)
                verify()
        finally:
            api(path + '/stop', {})
            wait(lambda: get(job_url)['state'] == 'CANCELED')
    print('PASS', flush=True)


if __name__ == '__main__':
    if not __debug__:
        raise SystemExit('Assertions must be enabled')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('lab', type=Path)
    parser.add_argument('--model-disabled', action='store_true', help='Require templates and direct evidence only')
    args = parser.parse_args()
    run(args.lab, args.model_disabled)
