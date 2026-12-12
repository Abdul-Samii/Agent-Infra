import time
from contextlib import ExitStack, closing, contextmanager
from uuid import UUID

from botocore.exceptions import BotoCoreError, ClientError
from pydantic import ValidationError

from agentinfra.aws.artifacts import S3Artifacts
from agentinfra.aws.clients import AWSSettings
from agentinfra.aws.queue import SQSQueue
from agentinfra.aws.state import DynamoState
from agentinfra.config import Scheduling
from agentinfra.queue.sqlite import MAX_MESSAGE_BYTES, Message
from agentinfra.storage.sqlite import StateError


@contextmanager
def aws_state(settings: AWSSettings):
    with closing(settings.client("dynamodb")) as client:
        yield DynamoState(client, settings.aws_table)


@contextmanager
def aws_artifacts(settings: AWSSettings):
    with closing(settings.client("s3")) as client:
        yield S3Artifacts(client, settings.aws_bucket)


@contextmanager
def aws_queue(settings: AWSSettings, *, reconcile: bool = False):
    with closing(settings.client("sqs")) as client:
        yield SQSQueue(client, settings.aws_queue, settings.aws_dead_letter if reconcile else None)


class AWSReconciler:
    def __init__(self, state: DynamoState, queue: SQSQueue, settings: Scheduling):
        self.state = state
        self.queue = queue
        self.settings = settings
        self.after = None

    def run(self) -> dict[str, int]:
        counts = {"sent": 0, "send_errors": 0, "failed": 0, "dead_letters": 0}
        for _ in range(10):
            dead = self.queue.dead_letter()
            if dead is None:
                break
            counts["dead_letters"] += 1
            if len(dead.payload.encode()) > MAX_MESSAGE_BYTES:
                continue
            try:
                message = Message.model_validate_json(dead.payload)
                self.state.observe_dead(str(message.run_id), message.generation)
            except ValidationError:
                continue
            except StateError as error:
                if str(error) != "unknown_run":
                    raise
        # The configured scan limit bounds the work even when most records are steps.
        rows, self.after = self.state.admin_page(self.after, 100)
        for row in rows:
            run_id, generation = row["id"], row["generation"]
            if row["status"] not in ("QUEUED", "RUNNING"):
                continue
            if row["deadline"] <= self.state.clock():
                counts["failed"] += self.state.fail_expired(run_id, generation)
                continue
            if row["dispatch_status"] != "PENDING" or row["next_try"] > self.state.clock():
                continue
            retry = min(30, self.settings.poll_seconds * 2 ** min(row["dispatch_attempts"], 10))
            if not self.state.reserve_dispatch(
                run_id,
                generation,
                self.settings.max_dispatch_attempts,
                retry,
            ):
                continue
            try:
                self.queue.send(Message(run_id=UUID(run_id), generation=generation))
            except (ClientError, BotoCoreError):
                self.state.event(run_id, "dispatch_error", row["cursor"], "send_outcome_unknown")
                counts["send_errors"] += 1
                continue
            counts["sent"] += self.state.mark_sent(run_id, generation)
        return counts


def bootstrap_emulator(settings: AWSSettings, scheduling: Scheduling) -> None:
    if settings.backend != "emulator":
        raise StateError("bootstrap_requires_emulator")
    with ExitStack() as stack:
        dynamo, sqs, s3 = [
            stack.enter_context(closing(settings.client(service)))
            for service in ("dynamodb", "sqs", "s3")
        ]
        for attempt in range(30):
            try:
                dynamo.list_tables(Limit=1)
                break
            except BotoCoreError:
                if attempt == 29:
                    raise
                time.sleep(1)
        try:
            dynamo.create_table(
                TableName=settings.aws_table,
                BillingMode="PAY_PER_REQUEST",
                AttributeDefinitions=[
                    {"AttributeName": name, "AttributeType": "S"} for name in ("pk", "sk")
                ],
                KeySchema=[
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"},
                ],
            )
        except dynamo.exceptions.ResourceInUseException:
            pass
        dynamo.get_waiter("table_exists").wait(
            TableName=settings.aws_table,
            WaiterConfig={"Delay": 1, "MaxAttempts": 30},
        )
        sqs.create_queue(QueueName=settings.aws_dead_letter)
        dead_url = SQSQueue(sqs, settings.aws_dead_letter).url
        arn = sqs.get_queue_attributes(QueueUrl=dead_url, AttributeNames=["QueueArn"])[
            "Attributes"
        ]["QueueArn"]
        sqs.create_queue(
            QueueName=settings.aws_queue,
            Attributes={
                "RedrivePolicy": f'{{"deadLetterTargetArn":"{arn}",'
                f'"maxReceiveCount":"{scheduling.max_receives}"}}',
            },
        )
        try:
            s3.head_bucket(Bucket=settings.aws_bucket)
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                raise
            options = {}
            if settings.aws_region != "us-east-1":
                options["CreateBucketConfiguration"] = {"LocationConstraint": settings.aws_region}
            s3.create_bucket(Bucket=settings.aws_bucket, **options)
