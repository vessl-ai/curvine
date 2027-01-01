"""Disposable S3 HTTP proxy with deterministic request holds and failures."""
import http.client
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

state = threading.Condition()
holds = set()
strips = set()
held = []
requests = []
responses = []
released = threading.Event()
unavailable = False
flat = False
corrupt = {}
replace_after = {}
reject_delete = set()
strip_response_etag = False


def body(handler):
    length = handler.headers.get('Content-Length')
    if length is not None:
        return handler.rfile.read(int(length))
    if handler.headers.get('Transfer-Encoding', '').lower() != 'chunked':
        return b''
    out = bytearray()
    while True:
        size = int(handler.rfile.readline().split(b';', 1)[0], 16)
        if not size:
            handler.rfile.readline()
            return bytes(out)
        out.extend(handler.rfile.read(size))
        handler.rfile.read(2)


def key(path):
    return path.split('?', 1)[0].lstrip('/')


def operation(method, path):
    query = path.split('?', 1)[1] if '?' in path else ''
    if method == 'PUT' and 'partNumber=' not in query:
        return 'put'
    if method == 'POST' and 'uploadId=' in query:
        return 'complete'
    if method == 'DELETE' and 'uploadId=' not in query:
        return 'delete'
    return method.lower()


def flat_list(handler):
    from urllib.parse import parse_qs, urlsplit
    import boto3
    from botocore.config import Config
    import xml.etree.ElementTree as ET
    parts = urlsplit(handler.path)
    bucket = parts.path.lstrip('/')
    query = parse_qs(parts.query)
    prefix = query.get('prefix', [''])[0]
    client = boto3.client('s3', endpoint_url='http://127.0.0.1:' + os.environ['S3_PROXY_UPSTREAM_PORT'],
                          region_name='us-east-1',
                          aws_access_key_id=os.environ['MOUNT_TEST_S3_ACCESS_KEY'],
                          aws_secret_access_key=os.environ['MOUNT_TEST_S3_SECRET_KEY'],
                          config=Config(s3={'addressing_style': 'path'}))
    root = ET.Element('ListBucketResult')
    for name, value in [('Name', bucket), ('Prefix', prefix), ('MaxKeys', '1000')]:
        ET.SubElement(root, name).text = value
    count = 0
    request = {'Bucket': bucket, 'Prefix': prefix}
    while True:
        page = client.list_objects_v2(**request)
        for obj in page.get('Contents', []):
            count += 1
            item = ET.SubElement(root, 'Contents')
            for name, value in [('Key', obj['Key']), ('LastModified', obj['LastModified'].strftime('%Y-%m-%dT%H:%M:%S.%fZ')),
                                ('ETag', obj['ETag']), ('Size', str(obj['Size'])), ('StorageClass', obj.get('StorageClass', 'STANDARD'))]:
                ET.SubElement(item, name).text = value
        if not page.get('IsTruncated'):
            break
        request['ContinuationToken'] = page['NextContinuationToken']
    ET.SubElement(root, 'KeyCount').text = str(count)
    ET.SubElement(root, 'IsTruncated').text = 'false'
    reply(handler, 200, ET.tostring(root, encoding='utf-8'), {'Content-Type': 'application/xml'})


def reply(handler, status, data=b'', headers=None):
    handler.send_response(status)
    for k, v in (headers or {}).items():
        if k.lower() not in ('connection', 'transfer-encoding', 'content-length'):
            handler.send_header(k, v)
    original_length = (headers or {}).get('Content-Length')
    length = original_length if handler.command == 'HEAD' and original_length is not None else str(len(data))
    handler.send_header('Content-Length', length)
    handler.end_headers()
    if handler.command != 'HEAD':
        handler.wfile.write(data)


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def control(self):
        global unavailable, flat, strip_response_etag
        data = json.loads(body(self))
        action = data['action']
        with state:
            if action == 'hold':
                token = (data['operation'], data['key'])
                holds.add(token)
                if data.get('strip'):
                    strips.add(token)
                result = {'ok': True}
            elif action == 'release':
                holds.clear()
                released.set()
                result = {'ok': True}
            elif action == 'reset':
                holds.clear()
                held.clear()
                strips.clear()
                requests.clear()
                responses.clear()
                released.clear()
                replace_after.clear()
                unavailable = False
                flat = False
                strip_response_etag = False
                result = {'ok': True}
            elif action == 'unavailable':
                unavailable = data['value']
                result = {'ok': True}
            elif action == 'no_etag':
                strip_response_etag = data['value']
                result = {'ok': True}
            elif action == 'flat':
                flat = True
                result = {'ok': True}
            elif action == 'reject_delete':
                reject_delete.add(data['key'])
                result = {'ok': True}
            elif action == 'corrupt':
                corrupt[data['key']] = data['data'].encode()
                result = {'ok': True}
            elif action == 'replace_after_get':
                replace_after[data['key']] = b'\x07' * (24 * 1024 * 1024)
                result = {'ok': True}
            elif action == 'status':
                result = {'held': held, 'requests': requests, 'responses': responses}
            else:
                raise ValueError(action)
        reply(self, 200, json.dumps(result).encode())

    def handle_request(self):
        global unavailable, flat, strip_response_etag
        if self.path == '/__control__':
            return self.control()
        data = body(self)
        op = operation(self.command, self.path)
        object_key = key(self.path)
        token = [op, object_key]
        wait = False
        with state:
            if unavailable:
                return reply(self, 503, b'proxy unavailable')
            if (op, object_key) in holds and token not in held:
                held.append(token)
                wait = True
                state.notify_all()
            entry = [self.command, self.path, self.headers.get('If-Match')]
            requests.append(entry)
        if wait:
            released.wait(90)
            if (op, object_key) in strips:
                if 'If-Match' in self.headers:
                    del self.headers['If-Match']
        if op == 'delete' and object_key in reject_delete:
            with state:
                reject_delete.remove(object_key)
                responses.append([op, object_key, 412, wait])
            return reply(self, 412, b'<Error><Code>PreconditionFailed</Code></Error>')
        chunked = self.headers.get('Transfer-Encoding', '').lower() == 'chunked'
        if flat and 'list-type=2' in self.path:
            return flat_list(self)
        headers = {k: v for k, v in self.headers.items()
                   if k.lower() not in ('connection', 'content-length')}
        conn = http.client.HTTPConnection('127.0.0.1', int(os.environ['S3_PROXY_UPSTREAM_PORT']), timeout=90)
        try:
            conn.request(self.command, self.path, body=data, headers=headers,
                         encode_chunked=chunked)
            response = conn.getresponse()
            output = response.read()
            if op in ('put', 'complete') and object_key in corrupt and 200 <= response.status < 300:
                import boto3
                bucket, object_name = object_key.split('/', 1)
                boto3.client('s3', endpoint_url='http://127.0.0.1:' + os.environ['S3_PROXY_UPSTREAM_PORT'],
                             region_name='us-east-1',
                             aws_access_key_id=os.environ['MOUNT_TEST_S3_ACCESS_KEY'],
                             aws_secret_access_key=os.environ['MOUNT_TEST_S3_SECRET_KEY']).put_object(
                                 Bucket=bucket, Key=object_name, Body=corrupt[object_key])
            replacement = None
            if op == 'get' and 200 <= response.status < 300:
                with state:
                    replacement = replace_after.pop(object_key, None)
            if replacement is not None:
                import boto3
                bucket, object_name = object_key.split('/', 1)
                boto3.client('s3', endpoint_url='http://127.0.0.1:' + os.environ['S3_PROXY_UPSTREAM_PORT'],
                             region_name='us-east-1',
                             aws_access_key_id=os.environ['MOUNT_TEST_S3_ACCESS_KEY'],
                             aws_secret_access_key=os.environ['MOUNT_TEST_S3_SECRET_KEY']).put_object(
                                 Bucket=bucket, Key=object_name, Body=replacement)
            with state:
                responses.append([op, object_key, response.status, wait])
            response_headers = dict(response.headers)
            if strip_response_etag and op in ('put', 'complete'):
                response_headers = {k: v for k, v in response_headers.items() if k.lower() != 'etag'}
            try:
                reply(self, response.status, output, response_headers)
            except (BrokenPipeError, ConnectionResetError):
                if not wait:
                    raise  # the former leader intentionally exits during a hold
        finally:
            conn.close()

    do_HEAD = handle_request
    do_GET = handle_request
    do_PUT = handle_request
    do_POST = handle_request
    do_DELETE = handle_request


server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
print(server.server_address[1], flush=True)
server.serve_forever()
