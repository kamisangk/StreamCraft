"""Start or clean up one isolated, loopback-only Kafka → Filter → MySQL / Kafka demonstration."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import runpy
import time
import urllib.request
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
import pymysql

from verify import login


PROBE = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'ai-p5/verify.py'))
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def get(url):
    with HTTP.open(url, timeout=10) as response:
        return json.load(response)


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def local(url):
    require(re.fullmatch(r'http://127[.]0[.]0[.]1:[0-9]+', url), 'Only loopback test endpoints are supported')
    return url


def run(args):
    lab = args.lab.resolve()
    marker = lab / 'stream-demo.json'
    urls = json.loads((lab / 'urls.json').read_text())
    base, flink = local(urls['service']), local(urls['flink'])
    api = login(base, json.loads((lab / 'credentials.json').read_text()))
    require(api('runtime-target')['jobManagerUrl'] == flink, 'Lab target mismatch')
    broker = os.environ['P5_KAFKA']
    local('http://' + broker)
    kafka = {'bootstrap.servers': broker, 'log_level': 0}
    admin = AdminClient(kafka)
    port = int(os.environ['P5_MYSQL_PORT'])
    db = os.environ['P5_MYSQL_DATABASE']
    credentials = dict(username=os.environ['P5_MYSQL_USER'], password=os.environ['P5_MYSQL_PASSWORD'])
    scope = dict(service=base, flink=flink, kafka=broker, mysqlPort=port, database=db)
    with pymysql.connect(host='127.0.0.1', port=port, user=credentials['username'], password=credentials['password'],
                         database=db, autocommit=True) as connection:
        cursor = connection.cursor()
        if args.action != 'start':
            record = json.loads(marker.read_text())
            require(record['scope'] == scope, 'Review the original lab before cleanup')
            name, job = record['resource'], record['job']
            require(re.fullmatch('p7_[a-f0-9]{32}', name) and re.fullmatch('[a-f0-9]{32}', job), 'Invalid receipt')
            status = get(flink + '/jobs/' + job)
            require(status['jid'] == job, 'Job identity changed')
            require(api('pipelines/' + str(record['pipeline']))['lastJobId'] == job,
                    'Pipeline has a different execution')
        if args.action == 'cleanup':
            require(status['state'] in ('CANCELED', 'FINISHED', 'FAILED'),
                    'Stop the demo in the console and wait for the terminal state first')
            topics = admin.list_topics(timeout=10).topics
            for topic in [name + '_in', name + '_out']:
                if topic in topics:
                    admin.delete_topics([topic])[topic].result(20)
            cursor.execute('DROP TABLE IF EXISTS ' + name)
            marker.unlink()
            return
        if args.action == 'resume':
            require(status['state'] == 'RUNNING', 'Only resume input for a running demo')
            path = 'pipelines/' + str(record['pipeline'])
            incoming, outgoing = name + '_in', name + '_out'
        else:
            require(not marker.exists(), 'A demo receipt already exists')
            require(not get(flink + '/overview')['jobs-running'], 'Use an idle, dedicated lab')
            name = 'p7_' + uuid4().hex
            incoming, outgoing = name + '_in', name + '_out'
            record = dict(scope=scope, resource=name)
            marker.write_text(json.dumps(record))
            for result in admin.create_topics([NewTopic(topic, 1, 1) for topic in (incoming, outgoing)]).values():
                result.result(20)
            cursor.execute(f'CREATE TABLE {name} (id INT PRIMARY KEY, amount INT)')
            graph = PROBE['order_graph'](name, broker, port, db, credentials)
            for node, (x, y) in zip(graph['nodes'], [(40, 200), (360, 200), (680, 36), (680, 374)]):
                node['ui'] = {'x': x, 'y': y}
            pid = api('pipelines', dict(name='P7 · Kafka 订单实时分流 ' + name[-6:],
                                         definitionJson=json.dumps(graph)))['id']
            path = 'pipelines/' + str(pid)
            record['pipeline'] = pid
            marker.write_text(json.dumps(record))
            saved = api(path + '/versions')
            job = api(path + '/run', dict(parallelism=1, testMode=False, baseRevision=saved['editableRevision']))['lastJobId']
            record['job'] = job
            marker.write_text(json.dumps(record))
            print('Submitted demo', pid, job, name, flush=True)

        def verified():
            version = api(path + '/versions')
            return version.get('runningVerified') and version.get('jobId') == job

        PROBE['wait'](verified)
        producer = Producer(kafka)
        consumer = Consumer({**kafka, 'group.id': name + '_check', 'enable.auto.commit': False})
        try:
            # Never replay a submission or an ambiguous batch after a Service restart.
            end = consumer.get_watermark_offsets(TopicPartition(incoming, 0), timeout=10)[1]
            sent = consumer.get_watermark_offsets(TopicPartition(outgoing, 0), timeout=10)[1]
            cursor.execute(f'SELECT COUNT(*), COALESCE(MAX(id), 0) FROM {name}')
            require(end == sent * 3 and cursor.fetchone() == (sent * 2, end), 'Review incomplete demo output first')
            consumer.assign([TopicPartition(outgoing, 0, sent)])
            start = end + 1
            first = start
            # Check both external sinks for each batch, independently of the node counters.
            while verified():
                for index, amount in enumerate((75, 150, 225), start):
                    producer.produce(incoming, json.dumps(dict(id=index, amount=amount)).encode())
                require(producer.flush(15) == 0, 'Input delivery timed out')
                message = consumer.poll(45)
                require(message and not message.error() and json.loads(message.value())['id'] == start,
                        'Unexpected Kafka output')

                def matched():
                    cursor.execute(f'SELECT id FROM {name} WHERE id BETWEEN %s AND %s ORDER BY id', (start, start + 2))
                    return [row[0] for row in cursor.fetchall()] == [start + 1, start + 2]

                PROBE['wait'](matched, 45)
                if start == first or (start - 1) % 30 == 0:
                    print('Verified input', start + 2, 'MySQL', (start + 2) // 3 * 2, 'Kafka', (start + 2) // 3, flush=True)
                start += 3
                time.sleep(args.interval)
        finally:
            consumer.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['start', 'resume', 'cleanup'])
    parser.add_argument('lab', type=Path)
    parser.add_argument('--interval', type=int, choices=range(2, 61), default=5, metavar='SECONDS')
    arguments = parser.parse_args()
    os.umask(0o077)
    with (arguments.lab / 'stream-demo.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(arguments)
