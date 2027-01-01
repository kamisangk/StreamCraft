"""Exercise a local unpacked distribution against disposable loopback Kafka and MySQL."""
import contextlib
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import runpy
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
import pymysql

BASELINE = Path(__file__).resolve().parents[1] / 'ai-p0/baseline'
java = runpy.run_path(str(BASELINE / 'run.py'))['java']


def wait(check, timeout=90):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = check()
        if value:
            return value
        time.sleep(.15)
    raise TimeoutError(check.__name__)


def boot(stack, work, dist, core, storage):
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = str(sock.getsockname()[1])
    base = 'http://127.0.0.1:' + port
    log = work / 'bootstrap.log'
    service = stack.enter_context(java(str(work), '-Duser.home=' + str(work), '-cp', str(dist / 'libs/*'),
        'com.streamcraft.service.StreamCraftServiceApplication', '--server.address=127.0.0.1', '--server.port=' + port,
        '--logging.file.name=' + str(log), '--spring.datasource.url=jdbc:sqlite:' + str(work / 'release.db'),
        '--streamcraft.replacement.enabled=true', '--streamcraft.replacement.directory=' + storage.as_uri(),
        '--streamcraft.pipeline.runtime.service-base-url=' + base, '--streamcraft.flink.checkpoint-interval-ms=1500',
        '--streamcraft.flink.checkpoint-storage=' + (work / 'checkpoints').as_uri(),
        '--streamcraft.flink.core-jar-path=' + str(core)))
    http = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPCookieProcessor())

    def token(data=None):
        with http.open(base + '/login', data, timeout=10) as page:
            return re.search(r'name="_csrf"[^>]*value="([^"]+)"', page.read().decode()).group(1)

    def ready():
        assert service.poll() is None
        match = log.exists() and re.search(r"Generated initial admin password for username 'admin': (\S+)", log.read_text())
        if match:
            try:
                return dict(username='admin', password=match.group(1), _csrf=token())
            except urllib.error.URLError:
                pass

    csrf = token(urllib.parse.urlencode(wait(ready)).encode())

    def api(path, body=None, method=None):
        request = urllib.request.Request(base + '/api/' + path, method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={'Content-Type': 'application/json', 'X-CSRF-TOKEN': csrf})
        with http.open(request, timeout=40) as response:
            return json.load(response)
    settings = api('settings/ai')
    if settings['revision'] == 0:
        api('settings/ai', dict(revision=0, enabled=True, draftsEnabled=False, deploymentsEnabled=True,
                                inspectionsEnabled=False, modelEnabled=False, timeoutMs=3000,
                                baseUrl='', modelName='', apiKey='', clearApiKey=False), 'PUT')
    return api


def order_graph(name, broker, port, database, credentials):
    incoming, outgoing = name + '_in', name + '_out'
    return dict(nodes=[
        dict(id='s', name='orders', type='SOURCE', operator='KAFKA_SOURCE', config=dict(authType='NONE',
             bootstrapServers=broker, topics=[incoming], groupId=name, consumeMode='earliest', format='JSON')),
        dict(id='f', name='gate', type='TRANSFORM', operator='FILTER', config=dict(condition='amount >= 100', onError='REJECT')),
        dict(id='m', name='matched', type='SINK', operator='MYSQL_SINK', config=dict(**credentials, table=name,
             url=f'jdbc:mysql://127.0.0.1:{port}/{database}?allowPublicKeyRetrieval=true&useSSL=false',
             fields=['id', 'amount'], writeMode='INSERT', batchSize=1)),
        dict(id='k', name='rejected', type='SINK', operator='KAFKA_SINK', config=dict(authType='NONE',
             bootstrapServers=broker, topic=outgoing, format='JSON', deliveryGuarantee='AT_LEAST_ONCE'))],
        edges=[dict(id=a+b, sourceNodeId=a, sourcePortId=p, targetNodeId=b, targetPortId='records')
               for a, p, b in [('s', 'records', 'f'), ('f', 'matched', 'm'), ('f', 'rejected', 'k')]])


def fixture(stack):
    env = os.environ
    broker = env['P5_KAFKA']
    assert re.fullmatch(r'127[.]0[.]0[.]1:[0-9]+', broker)
    kafka = {'bootstrap.servers': broker, 'log_level': 0}
    admin = AdminClient(kafka)
    name = 'p5_' + uuid4().hex
    incoming, outgoing = name + '_in', name + '_out'
    for topic, result in admin.create_topics([NewTopic(t, 1, 1) for t in (incoming, outgoing)]).items():
        result.result(20)
        stack.callback(lambda t=topic: admin.delete_topics([t])[t].result(20))
    producer = Producer(kafka)
    consumer = Consumer({**kafka, 'group.id': name, 'enable.auto.commit': False})
    stack.callback(consumer.close)
    consumer.assign([TopicPartition(outgoing, 0, 0)])
    port = int(env['P5_MYSQL_PORT'])
    database = env['P5_MYSQL_DATABASE']
    credentials = dict(username=env['P5_MYSQL_USER'], password=env['P5_MYSQL_PASSWORD'])
    database_conn = stack.enter_context(pymysql.connect(host='127.0.0.1', port=port, database=database,
        user=credentials['username'], password=credentials['password'], autocommit=True))
    cursor = database_conn.cursor()
    cursor.execute(f'CREATE TABLE {name} (id INT, amount INT)')
    stack.callback(cursor.execute, f'DROP TABLE {name}')
    graph = order_graph(name, broker, port, database, credentials)
    rows, rejects, received = [], [], []

    def publish(start, threshold):
        for index, amount in enumerate([75, 150, 225], start):
            producer.produce(incoming, json.dumps(dict(id=index, amount=amount)).encode())
            (rows if amount >= threshold else rejects).append(index)
        assert producer.flush(15) == 0

    def verify():
        def complete():
            message = consumer.poll(.2)
            if message is not None:
                assert not message.error()
                received.append(json.loads(message.value())['id'])
            cursor.execute(f'SELECT id FROM {name} ORDER BY id')
            actual = [r[0] for r in cursor.fetchall()]
            offset = consumer.committed([TopicPartition(incoming, 0)], timeout=10)[0].offset
            assert len(actual) <= len(rows) and len(received) <= len(rejects)
            if actual == rows and received == rejects and offset == len(rows) + len(rejects):
                incoming_end = consumer.get_watermark_offsets(TopicPartition(incoming, 0), timeout=10)
                outgoing_end = consumer.get_watermark_offsets(TopicPartition(outgoing, 0), timeout=10)
                assert incoming_end == (0, offset) and outgoing_end == (0, len(received))
                assert consumer.position([TopicPartition(outgoing, 0)])[0].offset == outgoing_end[1]
                return dict(committed=offset, mysql=actual, kafka=received.copy(), kafkaEnd=outgoing_end[1])
        evidence = wait(complete)
        evidence.update(mysqlCount=len(rows), kafkaCount=len(received))
        print(json.dumps(evidence), flush=True)
    return graph, publish, verify


def run(dist, work):
    storage = work / 'savepoints'
    storage.mkdir()
    core = work / 'core.jar'
    core.symlink_to(dist / 'flink-libs/streamcraft-core.jar')
    with contextlib.ExitStack() as stack:
        graph, publish, verify = fixture(stack)
        flink = stack.enter_context(java(str(work), '-Duser.home=' + str(work), '-cp', str(core),
                    str(Path(__file__).resolve().with_name('ProbeCluster.java')), stdout=subprocess.PIPE))
        cluster = 'http://127.0.0.1:' + str(int(flink.stdout.readline()))
        raw = urllib.request.build_opener(urllib.request.ProxyHandler({}))

        def get(path):
            with raw.open(cluster + '/jobs/' + path, timeout=8) as response:
                return json.load(response)

        api = boot(stack, work, dist, core, storage)
        api('runtime-target/standalone', dict(jobManagerUrl=cluster, authType='NONE'), 'PUT')
        pid = api('pipelines', dict(name='probe', definitionJson=json.dumps(graph)))['id']
        path = f'pipelines/{pid}'

        def revision():
            return api(path + '/versions')['editableRevision']

        def save(threshold):
            graph['nodes'][1]['config']['condition'] = f'amount >= {threshold}'
            api('pipelines', dict(id=pid, name='probe', baseRevision=revision(), definitionJson=json.dumps(graph)))

        def plan(rollback=False, parallelism=1):
            return api('deployment-plans' + ('/rollback' if rollback else ''),
                       dict(pipelineId=pid, baseRevision=revision(), parallelism=parallelism))

        def deploy(mode, prior=None, fail=False, backlog=None):
            review = plan(mode in ('ROLLBACK', 'RECOVER'))
            assert review['mode'] == mode and review.get('priorJobId') == prior
            started = datetime.now(timezone.utc).isoformat(timespec='milliseconds')
            start = time.monotonic()
            d = api('deployment-plans/' + review['planId'] + '/confirm',
                    dict(planRevision=review['planRevision'], idempotencyKey=review['planId']))
            job = d['jobId']
            print(mode, d['deploymentId'], job, started, flush=True)
            phases = []

            def observe():
                item = api('deployments/' + d['deploymentId'])
                phase = item['phase']
                if not phases or phases[-1] != phase:
                    phases.append(phase)
                    print(phase, item['reason'], flush=True)
                    # The stop request is durable. Withdraw just the probe's submission symlink
                    # before the worker can check availability for the replacement.
                    if fail and phase in ('STOPPING', 'SAVEPOINT_PENDING', 'VERIFY_OLD_TERMINAL'):
                        core.unlink(missing_ok=True)
                    if phase == 'VERIFY_OLD_TERMINAL':
                        wait(lambda: get(prior)['state'] == 'FINISHED', 20)
                        if backlog:
                            publish(*backlog)
                if phase in ('NEEDS_REVIEW', 'FAILED', 'RECOVERY_REQUIRED', 'RUNNING'):
                    return item
            item = wait(observe, 120)
            assert item['phase'] == ('RECOVERY_REQUIRED' if fail else 'RUNNING')
            if backlog:
                assert 'VERIFY_OLD_TERMINAL' in phases
            if prior:
                assert get(prior)['state'] == 'FINISHED'
                point = Path(urllib.parse.unquote(urllib.parse.urlsplit(item['savepoint']).path))
                assert point.parent == storage and (point / '_metadata').stat().st_size > 0
                print('savepoint', point.name, 'previous', prior, 'FINISHED', flush=True)
                if fail:
                    assert item['reason'] == 'PREFLIGHT_FAILED'
                    assert all(j['jid'] != job and j['state'] == 'FINISHED' for j in get('overview')['jobs'])
                    core.symlink_to(dist / 'flink-libs/streamcraft-core.jar')
                    return item
                restored = get(job + '/checkpoints')['latest']['restored']
                assert restored['is_savepoint'] and Path(urllib.parse.unquote(urllib.parse.urlsplit(restored['external_path']).path)) == point
            assert item['rawState'] == get(job)['state'] == 'RUNNING'
            assert [j['jid'] for j in get('overview')['jobs'] if j['state'] == 'RUNNING'] == [job]
            print(json.dumps(dict(mode=mode, revision=revision(), elapsedMs=round((time.monotonic()-start)*1000),
                                  ended=datetime.now(timezone.utc).isoformat(timespec='milliseconds'),
                                  restored=bool(prior), threshold=item['toThreshold'])), flush=True)
            return item

        first = deploy('START')['jobId']
        publish(1, 100)
        verify()
        save(200)
        for check in ('parallelism', 'storage'):
            if check == 'storage':
                storage.rmdir()
            try:
                plan(parallelism=2 if check == 'parallelism' else 1)
                raise AssertionError(check)
            except urllib.error.HTTPError as err:
                assert err.code == 409 and get(first)['state'] == 'RUNNING'
                print(check, 'blocked before stop', flush=True)
            if check == 'storage':
                storage.mkdir()
        second = deploy('REPLACE', first, backlog=(4, 200))['jobId']
        verify()
        if os.environ.get('P5_RESTART_BROKER'):
            subprocess.run([os.environ['P5_RESTART_BROKER']], check=True, timeout=80)
            print('broker restarted', flush=True)
        publish(7, 200)
        verify()
        third = deploy('ROLLBACK', second, backlog=(10, 100))['jobId']
        assert revision() == 3
        verify()
        save(250)
        failed = deploy('REPLACE', third, fail=True)
        recovered = deploy('RECOVER', third)
        assert revision() == 5 and failed['savepoint'] == recovered['savepoint']
        publish(13, 100)
        verify()
        api(path + '/stop', {})
        wait(lambda: get(recovered['jobId'])['state'] == 'CANCELED')
        print('PASS', flush=True)


if __name__ == '__main__':
    if not __debug__:
        raise SystemExit('Assertions must be enabled')
    with tempfile.TemporaryDirectory() as directory:
        run(Path(sys.argv[1]).resolve(), Path(directory))
