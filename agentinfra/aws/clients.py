import os
import re
from typing import Annotated, Literal
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.session import Session
from pydantic import Field, model_validator

from agentinfra.config import EnvironmentSettings

SERVICES = ("dynamodb", "sqs", "s3")
LOCAL_HOSTS = {"127.0.0.1", "::1", "localhost", "emulator"}
EMULATOR_ACCESS_KEY = "EMULATOR000000000000"
EMULATOR_SECRET_KEY = "0" * 40


def local_origin(value: str) -> tuple[str, str | None, int | None]:
    url = urlsplit(value)
    if (
        url.scheme not in ("http", "https")
        or url.hostname not in LOCAL_HOSTS
        or url.port is None
        or url.username is not None
        or url.password is not None
    ):
        raise ValueError("emulator endpoint must use HTTP(S) on loopback or the Compose emulator")
    return url.scheme, url.hostname, url.port


class AWSSettings(EnvironmentSettings):
    backend: Literal["sqlite", "emulator", "aws"] = "sqlite"
    aws_region: str = "us-east-1"
    aws_table: str = "agentinfra-local-state"
    aws_queue: str = "agentinfra-local-jobs"
    aws_dead_letter: str = "agentinfra-local-dead"
    aws_bucket: str = "agentinfra-local-artifacts"
    dynamodb_endpoint: str | None = None
    sqs_endpoint: str | None = None
    s3_endpoint: str | None = None
    emulator_ca_bundle: str | None = None
    aws_timeout: Annotated[float, Field(gt=0, le=10)] = 2

    @model_validator(mode="after")
    def endpoints_are_explicit(self):
        for service in SERVICES:
            endpoint = getattr(self, f"{service}_endpoint")
            if self.backend == "emulator":
                if endpoint is None:
                    raise ValueError("all three emulator endpoints are required")
                local_origin(endpoint)
                url = urlsplit(endpoint)
                if url.path not in ("", "/") or url.query or url.fragment:
                    raise ValueError("emulator endpoint must be an origin")
            elif endpoint is not None:
                raise ValueError("custom endpoints require emulator mode")
        for name in (self.aws_table, self.aws_queue, self.aws_dead_letter, self.aws_bucket):
            if not re.fullmatch(r"agentinfra-[a-z0-9-]{1,48}", name):
                raise ValueError("invalid AgentInfra resource name")
        if self.backend == "aws" and any(
            name.startswith("agentinfra-local-")
            for name in (self.aws_table, self.aws_queue, self.aws_dead_letter, self.aws_bucket)
        ):
            raise ValueError("AWS mode requires explicit non-local resource names")
        return self

    def client(self, service: str):
        if self.backend == "sqlite" or service not in SERVICES:
            raise ValueError("invalid AWS client")
        options = {
            "region_name": self.aws_region,
            "config": Config(
                connect_timeout=self.aws_timeout,
                read_timeout=self.aws_timeout,
                retries={"total_max_attempts": 1},
                ignore_configured_endpoint_urls=True,
                proxies={} if self.backend == "emulator" else None,
                s3={"addressing_style": "path"},
                user_agent_appid="agentinfra",
            ),
        }
        if self.backend == "emulator":
            endpoint = getattr(self, f"{service}_endpoint")
            origin = local_origin(endpoint)
            options.update(
                endpoint_url=endpoint,
                verify=self.emulator_ca_bundle or False,
                aws_access_key_id=EMULATOR_ACCESS_KEY,
                aws_secret_access_key=EMULATOR_SECRET_KEY,
            )
            isolated = Session(session_vars={"profile": (None, None, None, None)})
            for name in ("config_file", "credentials_file"):
                isolated.set_config_variable(name, os.devnull)
            isolated.set_config_variable("data_path", "")
            client = boto3.Session(
                botocore_session=isolated,
                aws_access_key_id=EMULATOR_ACCESS_KEY,
                aws_secret_access_key=EMULATOR_SECRET_KEY,
            ).client(service, **options)

            def enforce_origin(request, **_kwargs):
                if local_origin(request.url) != origin:
                    raise ValueError("emulator request escaped its configured origin")

            if self.emulator_ca_bundle is None and origin[0] == "https":
                import urllib3

                urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
            client.meta.events.register("before-send", enforce_origin)
            return client
        return boto3.Session().client(service, **options)
