import hashlib
import os
import re
import stat
from pathlib import Path
from tempfile import NamedTemporaryFile

MAX_ARTIFACT_BYTES = 65536


class ArtifactError(ValueError):
    pass


class Artifacts:
    def __init__(self, path: Path, *, initialize: bool = True):
        self.path = path
        if initialize:
            path.mkdir(mode=0o700, parents=True, exist_ok=True)

    def put(self, data: bytes, limit: int = MAX_ARTIFACT_BYTES) -> str:
        if len(data) > limit:
            raise ArtifactError("artifact_size")
        digest = hashlib.sha256(data).hexdigest()
        target = self.path / digest
        with NamedTemporaryFile(dir=self.path, delete=False) as stream:
            temporary = Path(stream.name)
            try:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
                try:
                    os.link(temporary, target)
                except FileExistsError:
                    self.get(digest, limit)
                fd = os.open(self.path, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
            finally:
                temporary.unlink(missing_ok=True)
        return digest

    def get(self, digest: str, limit: int = MAX_ARTIFACT_BYTES) -> bytes:
        if not re.fullmatch(r"[a-f0-9]{64}", digest):
            raise ArtifactError("artifact_digest")
        try:
            fd = os.open(self.path / digest, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, "rb") as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    raise ArtifactError("artifact_type")
                data = stream.read(limit + 1)
        except OSError:
            raise ArtifactError("artifact_unavailable") from None
        if len(data) > limit or hashlib.sha256(data).hexdigest() != digest:
            raise ArtifactError("artifact_integrity")
        return data
