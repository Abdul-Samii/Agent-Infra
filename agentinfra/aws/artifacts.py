import hashlib
import re
from contextlib import closing

from botocore.exceptions import ClientError

from agentinfra.storage.artifacts import MAX_ARTIFACT_BYTES, ArtifactError


class S3Artifacts:
    def __init__(self, client, bucket: str):
        self.client = client
        self.bucket = bucket

    def _key(self, digest: str) -> str:
        if not re.fullmatch(r"[a-f0-9]{64}", digest):
            raise ArtifactError("artifact_digest")
        return f"artifacts/{digest}"

    def put(self, data: bytes, limit: int = MAX_ARTIFACT_BYTES) -> str:
        if len(data) > limit:
            raise ArtifactError("artifact_size")
        digest = hashlib.sha256(data).hexdigest()
        try:
            self.client.put_object(
                Bucket=self.bucket,
                Key=self._key(digest),
                Body=data,
                IfNoneMatch="*",
            )
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] not in (409, 412):
                raise
            self.get(digest, limit)
        return digest

    def get(self, digest: str, limit: int = MAX_ARTIFACT_BYTES) -> bytes:
        try:
            result = self.client.get_object(Bucket=self.bucket, Key=self._key(digest))
            with closing(result["Body"]) as body:
                data = body.read(limit + 1)
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                raise
            raise ArtifactError("artifact_unavailable") from None
        if len(data) > limit or hashlib.sha256(data).hexdigest() != digest:
            raise ArtifactError("artifact_integrity")
        return data
