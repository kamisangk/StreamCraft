"""Run against one locally unpacked distribution. Never use an existing database."""
import contextlib
import http.server
import json
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request


class Fixture(http.server.BaseHTTPRequestHandler):
    writes = 0

    def log_message(self, *args):
        pass

    def do_GET(self):
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(b'[{"id":"sample"}]')

    def do_POST(self):
        self.rfile.read(int(self.headers.get('Content-Length', 0)))
        Fixture.writes += 1
        self.send_response(200)
        self.end_headers()


@contextlib.contextmanager
def java(work, *args, stdout=subprocess.DEVNULL):
    env = dict(PATH=os.environ['PATH'], HOME=work, TMPDIR=work)
    process = subprocess.Popen(['java', '-XX:ActiveProcessorCount=2', '-Xmx768m',
                                '-Djava.io.tmpdir=' + work, *args], cwd=work, env=env,
                               stdout=stdout, stdin=subprocess.PIPE, stderr=subprocess.DEVNULL,
                               start_new_session=True)
    try:
        yield process
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(8)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()


def lifecycle(base, password, cluster, fixture):
    http = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPCookieProcessor())

    def token(page):
        return re.search(r'name="_csrf"[^>]*value="([^"]+)"', page.read().decode()).group(1)

    login = base + '/login'
    form = dict(username='admin', password=password, _csrf=token(http.open(login, timeout=10)))
    csrf = token(http.open(login, urllib.parse.urlencode(form).encode(), timeout=10))

    def api(path, body=None, method=None):
        print(method or ('GET' if body is None else 'POST'), path, flush=True)
        req = urllib.request.Request(base + '/api/' + path, method=method,
                                     data=None if body is None else json.dumps(body).encode(),
                                     headers={'Content-Type': 'application/json', 'X-CSRF-TOKEN': csrf})
        with http.open(req, timeout=90) as response:
            return json.load(response)

    api('runtime-target/standalone', dict(jobManagerUrl=cluster, authType='NONE'), 'PUT')
    graph = dict(nodes=[dict(id='a', type='SOURCE', name='input', operator='HTTP_SOURCE',
                             config=dict(url=fixture + '/in', maxPolls=0, sampleData=['{"id":"sample"}'])),
                        dict(id='b', type='SINK', name='output', operator='HTTP_SINK',
                             config=dict(url=fixture + '/out', method='POST'))],
                 edges=[dict(id='ab', sourceNodeId='a', sourcePortId='records',
                             targetNodeId='b', targetPortId='records')])
    data = dict(name='baseline', definitionJson=json.dumps(graph))
    path = 'pipelines/' + str(api('pipelines', data)['id'])
    preview = api('pipelines/preview', data)
    if 'sample' not in json.dumps(preview['outputs']) or Fixture.writes:
        raise RuntimeError('preview failed or wrote to sink')
    job = api(path + '/run', dict(parallelism=1, testMode=False))['lastJobId']

    def await_state(expected):
        for _ in range(60):
            with flink_http.open(cluster + '/jobs/' + job, timeout=5) as response:
                info = json.load(response)
            if info['jid'] == job and info['state'] == expected:
                print('Flink', expected)
                return
            time.sleep(0.5)
        raise RuntimeError('unexpected Flink state ' + info['state'])

    flink_http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    await_state('RUNNING')
    detail = api(path)
    if detail['lastRunStatus'] != 'RUNNING' or detail['lastJobId'] != job:
        raise RuntimeError('Service disagrees with Flink')
    api(path + '/metrics')
    api(path + '/stop', {})
    await_state('CANCELED')


def main(dist, work):
    core = str(dist / 'flink-libs/streamcraft-core.jar')
    source = str(Path(__file__).resolve().with_name('LocalCluster.java'))
    with http.server.HTTPServer(('127.0.0.1', 0), Fixture) as fixture, \
            java(work, '-cp', core, source, stdout=subprocess.PIPE) as flink:
        threading.Thread(target=fixture.serve_forever, daemon=True).start()
        cluster = 'http://127.0.0.1:' + str(int(flink.stdout.readline()))
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        base = 'http://127.0.0.1:' + str(port)
        log = Path(work) / 'bootstrap.log'
        with java(work, '-cp', str(dist / 'libs/*'), 'com.streamcraft.service.StreamCraftServiceApplication',
                  '--server.address=127.0.0.1', '--server.port=' + str(port), '--logging.file.name=' + str(log),
                  '--streamcraft.pipeline.runtime.service-base-url=' + base,
                  '--streamcraft.flink.checkpoint-storage=' + (Path(work) / 'checkpoints').as_uri(),
                  '--streamcraft.flink.core-jar-path=' + core) as service:
            for _ in range(180):
                if service.poll() is not None:
                    raise RuntimeError('Service startup failed')
                if log.exists():
                    match = re.search(r"Generated initial admin password for username 'admin': (\S+)", log.read_text())
                    if match:
                        lifecycle(base, match.group(1), cluster, 'http://127.0.0.1:' + str(fixture.server_port))
                        return
                time.sleep(0.25)
            raise TimeoutError('Service startup timed out')


if __name__ == '__main__':
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as work:
        main(Path(sys.argv[1]).resolve(), work)
