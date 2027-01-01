"""Independent S3 checks, bypassing the fault-injection proxy."""
import os
import sys

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def setting(name):
    return os.environ['MOUNT_TEST_S3_' + name]


s3 = boto3.client('s3', endpoint_url=setting('ENDPOINT'), region_name='us-east-1',
                  aws_access_key_id=setting('ACCESS_KEY'),
                  aws_secret_access_key=setting('SECRET_KEY'),
                  config=Config(s3={'addressing_style': 'path'}, retries={'max_attempts': 1}))
bucket, action, key = sys.argv[1:4]
if action == 'init':
    s3.create_bucket(Bucket=bucket)
    assert s3.get_bucket_versioning(Bucket=bucket).get('Status') != 'Enabled'
elif action == 'put':
    s3.put_object(Bucket=bucket, Key=key, Body=b'replaced')
elif action == 'put-other':
    s3.put_object(Bucket=bucket, Key=key, Body=b'abcdefgh')
elif action == 'put-large':
    s3.put_object(Bucket=bucket, Key=key, Body=b'p' * (3 * 1024 * 1024))
elif action == 'put-multi':
    s3.put_object(Bucket=bucket, Key=key, Body=b'\x03' * (24 * 1024 * 1024))
elif action == 'remove':
    s3.delete_object(Bucket=bucket, Key=key)
elif action == 'directory':
    s3.put_object(Bucket=bucket, Key=key + '/', Body=b'')
elif action == 'copy':
    s3.copy_object(Bucket=bucket, Key=key + '-dst', CopySource={'Bucket': bucket, 'Key': key})
elif action in ('read', 'status'):
    try:
        if action == 'status':
            obj = s3.head_object(Bucket=bucket, Key=key)
            print(obj['ETag'], obj['ContentLength'], obj['LastModified'].timestamp())
        else:
            obj = s3.get_object(Bucket=bucket, Key=key)
            sys.stdout.buffer.write(obj['Body'].read())
    except ClientError as error:
        if error.response['ResponseMetadata']['HTTPStatusCode'] != 404:
            raise
        sys.stdout.buffer.write(b'not found')
else:
    raise ValueError(action)
