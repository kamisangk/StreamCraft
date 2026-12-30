"""Loopback test double for StreamCraft chat completions. No inference or outbound requests."""
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re

MODEL = 'streamcraft-fixture'


def completion(prompt):
    facts = re.search(r'State=([A-Z_]+), metrics available=([0-9]+)/([0-9]+)$', prompt)
    if facts:
        state, available, total = facts.groups()
        if state == 'UNKNOWN':
            return 'UNKNOWN_STATE'
        return 'METRIC_GAP' if int(available) < int(total) else 'SNAPSHOT'
    # Service projects the vocabulary and validates the returned action and exact decimal.
    terms = prompt.partition('Terms: ')[2].split()
    if terms == ['increase', 'the', 'limit', 'to', '999999999']:
        return '{'  # Reserved negative case for the integration probe.
    numbers = [term for term in terms if re.fullmatch(r'[0-9]+(?:[.][0-9]+)?', term)]
    if len(numbers) != 1:
        return '{}'
    action = 'CREATE' if 'mysql' in terms else 'THRESHOLD'
    return json.dumps(dict(action=action, threshold=numbers[0]))


class Fixture(BaseHTTPRequestHandler):
    timeout = 5

    def log_message(self, *args):
        pass  # Never record incoming data.

    def reply(self, body):
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path != '/health':
            return self.send_error(404)
        self.reply(dict(fixture=MODEL))

    def do_POST(self):
        if self.path != '/v1/chat/completions':
            return self.send_error(404)
        if self.headers.get('Authorization') != 'Bearer fixture-only':
            return self.send_error(401)
        try:
            size = int(self.headers.get('Content-Length', '0'))
            if not 0 < size <= 16384:
                return self.send_error(413)
            body = json.loads(self.rfile.read(size))
            message, = body['messages']
            if body['model'] != MODEL or message['role'] != 'user':
                return self.send_error(400)
            answer = completion(message['content'])
        except (ValueError, KeyError, TypeError):
            return self.send_error(400)
        choice = dict(index=0, finish_reason='stop', message=dict(role='assistant', content=answer))
        self.reply(dict(id='chatcmpl-fixture', object='chat.completion', created=1, model=MODEL, choices=[choice]))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, required=True)
    with ThreadingHTTPServer(('127.0.0.1', parser.parse_args().port), Fixture) as server:
        print('Deterministic StreamCraft test fixture on loopback', server.server_port, flush=True)
        server.serve_forever()
