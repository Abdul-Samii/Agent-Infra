import math
from urllib.parse import urlsplit, urlunsplit

from botocore.exceptions import ClientError

from agentinfra.queue.sqlite import Delivery, Message


class SQSQueue:
    def __init__(self, client, name: str, dead_name: str | None = None):
        self.client = client
        self.url = self._queue_url(name)
        self.dead_url = self._queue_url(dead_name) if dead_name else None

    def _queue_url(self, name: str) -> str:
        url = urlsplit(self.client.get_queue_url(QueueName=name)["QueueUrl"])
        endpoint = urlsplit(self.client.meta.endpoint_url)
        if not url.path.startswith("/") or url.path.rsplit("/", 1)[-1] != name:
            raise ValueError("unexpected_queue_url")
        return urlunsplit((endpoint.scheme, endpoint.netloc, url.path, "", ""))

    def send(self, message: Message, delay: float = 0) -> str:
        return self.client.send_message(
            QueueUrl=self.url,
            MessageBody=message.model_dump_json(),
            DelaySeconds=math.ceil(delay),
        )["MessageId"]

    def receive(self, visibility: float, maximum: int) -> Delivery | None:
        raw = self._receive(self.url, visibility)
        return self._delivery(raw) if raw else None

    def _receive(self, url: str, visibility: float) -> dict | None:
        messages = self.client.receive_message(
            QueueUrl=url,
            MaxNumberOfMessages=1,
            VisibilityTimeout=math.ceil(visibility),
            WaitTimeSeconds=0,
            MessageSystemAttributeNames=["ApproximateReceiveCount"],
        ).get("Messages", [])
        return messages[0] if messages else None

    @staticmethod
    def _delivery(raw: dict) -> Delivery:
        return Delivery(
            raw["MessageId"],
            raw["Body"],
            raw["ReceiptHandle"],
            int(raw["Attributes"]["ApproximateReceiveCount"]),
        )

    def dead_letter(self) -> Delivery | None:
        if self.dead_url is None:
            return None
        raw = self._receive(self.dead_url, 30)
        return self._delivery(raw) if raw else None

    def extend(self, receipt: str, visibility: float) -> bool:
        return self._receipt_call(
            self.client.change_message_visibility,
            self.url,
            receipt,
            VisibilityTimeout=math.ceil(visibility),
        )

    def defer(self, receipt: str, delay: float) -> bool:
        return self.extend(receipt, delay)

    def acknowledge(self, receipt: str) -> bool:
        return self._receipt_call(self.client.delete_message, self.url, receipt)

    def quarantine(self, receipt: str, reason: str) -> bool:
        # Keep poison deliveries on the native bounded redrive path.
        return self.defer(receipt, 1)

    @staticmethod
    def _receipt_call(operation, url: str, receipt: str, **fields) -> bool:
        try:
            operation(QueueUrl=url, ReceiptHandle=receipt, **fields)
        except ClientError as error:
            if error.response["Error"]["Code"] in {
                "ReceiptHandleIsInvalid",
                "MessageNotInflight",
                "InvalidParameterValue",
            }:
                return False
            raise
        return True
