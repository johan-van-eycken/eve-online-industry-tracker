"""In-memory S3 client with ETags and the conditional-write checks the sync store uses."""

import hashlib

import pytest

ClientError = pytest.importorskip("botocore.exceptions").ClientError


def _error(code: str, status: int, op: str) -> ClientError:
    return ClientError({"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, op)


class FakeS3:
    def __init__(self):
        self.objects: dict[tuple[str, str], tuple[bytes, str]] = {}
        self.puts: list[str] = []  # keys in write order

    def put_object(self, Bucket, Key, Body, IfNoneMatch=None, IfMatch=None):
        current = self.objects.get((Bucket, Key))
        if IfNoneMatch == "*" and current is not None:
            raise _error("PreconditionFailed", 412, "PutObject")
        if IfMatch is not None and current is None:
            raise _error("NoSuchKey", 404, "PutObject")
        if IfMatch is not None and current[1] != IfMatch:
            raise _error("PreconditionFailed", 412, "PutObject")
        body = Body.encode() if isinstance(Body, str) else bytes(Body)
        etag = '"' + hashlib.md5(body + str(len(self.puts)).encode()).hexdigest() + '"'
        self.objects[(Bucket, Key)] = (body, etag)
        self.puts.append(Key)
        return {"ETag": etag}

    def get_object(self, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise _error("NoSuchKey", 404, "GetObject")
        body, etag = self.objects[(Bucket, Key)]

        class _Stream:
            def read(self_inner):
                return body

        return {"Body": _Stream(), "ETag": etag}

    def delete_object(self, Bucket, Key):
        self.objects.pop((Bucket, Key), None)
        return {}

    def upload_file(self, Filename, Bucket, Key):
        with open(Filename, "rb") as fh:
            self.put_object(Bucket=Bucket, Key=Key, Body=fh.read())

    def download_file(self, Bucket, Key, Filename):
        if (Bucket, Key) not in self.objects:
            raise _error("404", 404, "HeadObject")
        with open(Filename, "wb") as fh:
            fh.write(self.objects[(Bucket, Key)][0])
