import json
import os
import re
import stat
from pathlib import Path
from typing import Annotated

from pydantic import Field

from agentinfra.models import Finding, Fixture, Report, Schema, ToolCall, ToolResult

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
FILE_PATTERN = r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}\.tf\.json"


class ToolError(Exception):
    pass


class Empty(Schema):
    pass


class Read(Schema):
    path: Annotated[str, Field(pattern=f"^{FILE_PATTERN}$", max_length=128)]


TOOLS = {
    "list_files": Empty,
    "read_file": Read,
    "check_config": Empty,
    "generate_report": Empty,
}


class Registry:
    def __init__(self, fixture: Fixture, max_bytes: int, root: Path = FIXTURES):
        if fixture not in ("safe", "unsafe"):
            raise ToolError
        self.fixture = fixture
        self.root = root
        self.max_bytes = max_bytes

    def _open_dir(self) -> int:
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        root_fd = os.open(self.root, flags)
        try:
            return os.open(self.fixture, flags, dir_fd=root_fd)
        finally:
            os.close(root_fd)

    def list_files(self) -> list[str]:
        directory = self._open_dir()
        try:
            names = []
            with os.scandir(directory) as entries:
                for entry in entries:
                    if re.fullmatch(FILE_PATTERN, entry.name):
                        if not entry.is_file(follow_symlinks=False) or len(names) >= 32:
                            raise ToolError
                        names.append(entry.name)
            return sorted(names)
        finally:
            os.close(directory)

    def read(self, path: str) -> str:
        if not re.fullmatch(FILE_PATTERN, path):
            raise ToolError
        directory = self._open_dir()
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
            with os.fdopen(fd, "rb") as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    raise ToolError
                data = stream.read(self.max_bytes + 1)
        finally:
            os.close(directory)
        if len(data) > self.max_bytes:
            raise ToolError
        content = data.decode("utf-8")
        if any(ord(char) < 32 and char not in "\r\n\t" for char in content):
            raise ToolError
        return content

    def report(self) -> Report:
        findings = []
        total_bytes = 0
        for path in self.list_files():
            content = self.read(path)
            total_bytes += len(content.encode())
            if total_bytes > self.max_bytes:
                raise ToolError
            findings.extend(check_config(path, content))
        return Report(fixture=self.fixture, findings=findings)

    def execute(self, call: ToolCall) -> ToolResult:
        try:
            args = TOOLS[call.name].model_validate(call.arguments)
            if isinstance(args, Read):
                data = self.read(args.path)
            elif call.name == "list_files":
                data = self.list_files()
            elif call.name == "check_config":
                data = [finding.model_dump() for finding in self.report().findings]
            else:
                data = self.report().model_dump()
            return ToolResult(call_id=call.call_id, data=data)
        except (KeyError, OSError, ValueError, TypeError, RecursionError, AttributeError):
            raise ToolError from None


def check_config(path: str, content: str) -> list[Finding]:
    resources = json.loads(content).get("resource", {})
    groups = resources.get("aws_security_group", {}).values()
    buckets = resources.get("aws_s3_bucket_public_access_block", {}).values()
    findings = []
    if any(
        (
            ingress.get("protocol") in ("-1", -1)
            or (
                ingress.get("protocol") in ("tcp", "6", 6)
                and ingress["from_port"] <= 22 <= ingress["to_port"]
            )
        )
        and (
            "0.0.0.0/0" in ingress.get("cidr_blocks", [])
            or "::/0" in ingress.get("ipv6_cidr_blocks", [])
        )
        for group in groups
        for ingress in group.get("ingress", [])
    ):
        findings.append(Finding(rule_id="SSH_OPEN_WORLD", severity="high", evidence=path))
    if any(
        bucket.get(key) is not True
        for bucket in buckets
        for key in (
            "block_public_acls",
            "ignore_public_acls",
            "block_public_policy",
            "restrict_public_buckets",
        )
    ):
        findings.append(
            Finding(rule_id="S3_PUBLIC_ACCESS_BLOCK_DISABLED", severity="high", evidence=path)
        )
    return findings
