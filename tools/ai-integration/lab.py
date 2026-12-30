"""Linux test lab. Source temp/test/env before start. Stop ends all MiniCluster jobs."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import secrets
import signal
import socket
import subprocess
import sys
import time
import urllib.request


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1] / 'temp/test'
LAB = ROOT / 'lab'
DIST = ROOT / 'dist'
CORE = DIST / 'flink-libs/streamcraft-core.jar'
URLS = LAB / 'urls.json'
CREDENTIALS = LAB / 'credentials.json'
HEALTH = dict(fixture='/health', flink='/overview', service='/login')
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def identity(pid):
    # Compare the Linux process start time before sending a signal after a restart.
    try:
        fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
        return None if fields[0] == 'Z' else fields[19]
    except FileNotFoundError:
        return None


def running(name):
    path = LAB / (name + '.pid')
    if path.exists():
        pid, started = json.loads(path.read_text())
        if started and identity(pid) == started:
            return pid


def stop():
    for name in reversed(HEALTH):
        pid = running(name)
        if pid:
            try:
                os.killpg(pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            for _ in range(150):
                if not running(name):
                    break
                time.sleep(.1)
            else:
                raise SystemExit(f'{name} did not stop')
        (LAB / (name + '.pid')).unlink(missing_ok=True)
    URLS.unlink(missing_ok=True)


def healthy(name, url):
    try:
        with HTTP.open(url + HEALTH[name], timeout=2) as response:
            return response.status == 200
    except OSError:
        return False


def launch(name, command, url=None, **env):
    log = LAB / (name + '.log')
    with log.open('wb') as output:
        process = subprocess.Popen(command, cwd=LAB, start_new_session=True,
            stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
            env=dict(PATH=os.environ['PATH'], HOME=str(LAB), TMPDIR=str(LAB), **env))
    (LAB / (name + '.pid')).write_text(json.dumps([process.pid, identity(process.pid)]))
    deadline = time.monotonic() + 90
    while process.poll() is None and time.monotonic() < deadline:
        if not url:  # MiniCluster reports its OS-assigned REST port on stdout.
            port = re.search(r'^([0-9]+)$', log.read_text(), re.M)
            if port:
                url = 'http://127.0.0.1:' + port[1]
        if url and healthy(name, url) and process.poll() is None:
            return url
        time.sleep(.2)
    raise SystemExit(f'{name} startup failed. Check private log {log}')


def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return str(sock.getsockname()[1])


def credentials():
    # Service emits its one-time password to the protected bootstrap log.
    log = LAB / 'service.log'
    for _ in range(100):
        match = re.search(rb"Generated initial admin password for username 'admin': (\S+)", log.read_bytes())
        if match:
            password = match[1].decode()
            CREDENTIALS.write_text(json.dumps(dict(username='admin', password=password)))
            with log.open('r+b') as output:
                output.seek(match.start(1))
                output.write(b'*' * len(match[1]))
        if CREDENTIALS.exists():
            return json.loads(CREDENTIALS.read_text())
        time.sleep(.1)
    raise SystemExit('Missing lab admin credentials')


def start(disabled):
    from fixture import MODEL
    from verify import login

    if any(running(name) for name in HEALTH):
        raise SystemExit('Lab already active. Check status before stopping.')
    if not CORE.is_file():
        raise SystemExit(f'Unpack the distribution under {DIST}')
    stop()
    for folder in ('savepoints', 'checkpoints'):
        (LAB / folder).mkdir(exist_ok=True)
    java = ['java', '-XX:ActiveProcessorCount=2', '-Xmx768m', '-Duser.home=' + str(LAB),
            '-Djava.io.tmpdir=' + str(LAB), '-cp']
    urls = {}
    try:
        if not disabled:
            port = free_port()
            urls['fixture'] = launch('fixture', [sys.executable, str(HERE / 'fixture.py'), '--port', port],
                                     'http://127.0.0.1:' + port)
        urls['flink'] = launch('flink', java + [str(CORE), str(HERE.parent / 'ai-p5/ProbeCluster.java'), '--lab'])
        port = free_port()
        base = 'http://127.0.0.1:' + port
        urls['service'] = launch('service', java + [str(DIST / 'libs/*'),
            'com.streamcraft.service.StreamCraftServiceApplication', '--server.address=127.0.0.1',
            '--server.port=' + port, '--logging.file.name=', '--logging.file.path=',
            '--spring.datasource.url=jdbc:sqlite:' + str(LAB / 'lab.db'),
            '--streamcraft.ai.enabled=true', '--streamcraft.ai.drafts.enabled=true',
            '--streamcraft.ai.deployments.enabled=true', '--streamcraft.ai.inspections.enabled=true',
            '--streamcraft.ai.model.enabled=' + str(not disabled).lower(),
            '--streamcraft.ai.model.name=' + MODEL,
            '--streamcraft.ai.model.base-url=' + urls.get('fixture', '') + '/v1',
            '--streamcraft.replacement.enabled=true',
            '--streamcraft.replacement.directory=' + (LAB / 'savepoints').as_uri(),
            '--streamcraft.pipeline.runtime.service-base-url=' + base,
            '--streamcraft.flink.checkpoint-interval-ms=1500',
            '--streamcraft.flink.checkpoint-storage=' + (LAB / 'checkpoints').as_uri(),
            '--streamcraft.flink.core-jar-path=' + str(CORE)], base,
            STREAMCRAFT_AI_MODEL_API_KEY='fixture-only', STREAMCRAFT_INTERNAL_TOKEN=secrets.token_hex(32))
        api = login(base, credentials())
        api('runtime-target/standalone', dict(jobManagerUrl=urls['flink'], authType='NONE'), 'PUT')
        URLS.write_text(json.dumps(urls))
    except BaseException:
        stop()
        raise
    print(urls, 'Private login file', CREDENTIALS)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('start', 'status', 'stop'))
    parser.add_argument('--model-disabled', action='store_true')
    args = parser.parse_args()
    os.umask(0o077)
    LAB.mkdir(exist_ok=True)
    LAB.chmod(0o700)
    with (LAB / 'lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if args.action == 'start':
            start(args.model_disabled)
        elif args.action == 'stop':
            stop()
        else:
            urls = json.loads(URLS.read_text()) if URLS.exists() else {}
            ready = bool(urls)
            for name in HEALTH:
                if name in urls or running(name):
                    ok = bool(running(name) and name in urls and healthy(name, urls[name]))
                    print(name, urls.get(name, ''), 'ready' if ok else 'unavailable')
                    ready &= ok
            if not urls:
                print('Lab is stopped or startup incomplete')
            sys.exit(0 if ready else 1)
