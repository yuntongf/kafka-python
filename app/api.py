from dataclasses import dataclass, field
from functools import wraps
from typing import Callable

from app import serialize
from app.parse import Parser
from app.serialize import Serializer


@dataclass(kw_only=True)
class Request:
    api_key: int
    api_version: int
    corr_id: int
    body: bytes

    @classmethod
    async def from_bytes(cls, msg_raw: bytes) -> "Request":
        api_key = int.from_bytes(msg_raw[:2], "big")
        api_version = int.from_bytes(msg_raw[2:4], "big")
        corr_id = int.from_bytes(msg_raw[4:8], "big")
        return cls(
            api_key=api_key,
            api_version=api_version,
            corr_id=corr_id,
            body=msg_raw[8:],
        )


@dataclass(kw_only=True)
class Response:
    corr_id: int
    err_code: int

    def to_bytes(self) -> bytes:
        raw = self.get_msg()

        resp_sz = int.to_bytes(len(raw), length=4, byteorder="big")
        raw = resp_sz + raw

        return raw

    def get_msg(self) -> bytes:
        raise NotImplementedError


@dataclass(kw_only=True)
class ErrorResponse(Response):
    def get_msg(self) -> bytes:
        serializer = Serializer().integer(self.corr_id, 4).integer(self.err_code, 2)

        return serializer.raw


@dataclass
class Topic:
    name: str
    id: int = 0
    is_internal: bool = False
    partitions: list = field(default_factory=list)
    topic_authorized_operations: int = 0

    def to_bytes(self) -> bytes:
        partitions_raw = b"\x01"
        serializer = (
            Serializer()
            .string(self.name)
            .integer(self.id, 16)
            .integer(int(self.is_internal), 1)
            .raw_bytes(partitions_raw)
            .integer(self.topic_authorized_operations, 4)
        )
        return serializer.raw


@dataclass(kw_only=True)
class DescribeTopicPartitionsResponse(Response):
    topics: list[Topic]
    next_cursor: bytes = b"\xff"
    throttle_time_ms: int = 0

    def get_msg(self) -> bytes:
        topics_raw = b""
        for topic in self.topics:
            topics_raw += topic.to_bytes()
        topics_raw += b"\x00"

        serializer = (
            Serializer()
            .integer(self.corr_id, 4)
            .raw_bytes(b"\x00")
            .integer(self.throttle_time_ms, 4)
            .integer(len(self.topics) + 1, 1)
            .integer(self.err_code, 2)
            .raw_bytes(topics_raw)
            .raw_bytes(self.next_cursor)
            .raw_bytes(b"\x00")
        )
        return serializer.raw


@dataclass(kw_only=True)
class ApiVersionResponse(Response):
    body: bytes = b""
    throttle_time_ms: int = 0

    def get_msg(self) -> bytes:
        serializer = (
            Serializer()
            .integer(self.corr_id, 4)
            .integer(self.err_code, 2)
            .raw_bytes(self.body)
            .integer(self.throttle_time_ms, 4)
            .raw_bytes(b"\x00")
        )
        return serializer.raw


ApiHandler = Callable[[Request], Response]


@dataclass
class ApiRegistry:
    versions: dict[int, tuple[int, int]] = field(default_factory=dict)
    handlers: dict[int, ApiHandler] = field(default_factory=dict)


API_REGISTRY = ApiRegistry()


def api(api_key: int, min_version: int = 0, max_version: int = 0):
    def decorator(fn: ApiHandler):
        @wraps(fn)
        def guarded_fn(req: Request) -> Response:
            mn, mx = API_REGISTRY.versions[api_key]
            if req.api_version < mn or req.api_version > mx:
                return ErrorResponse(corr_id=req.corr_id, err_code=35)
            return fn(req)

        if api_key not in API_REGISTRY.versions:
            API_REGISTRY.versions[api_key] = (min_version, max_version)
            API_REGISTRY.handlers[api_key] = guarded_fn

        return guarded_fn

    return decorator


@dataclass
class ApiVersionEntry:
    api_key: int
    min_version: int
    max_version: int
    tagged: bytes = b"\x00"

    def to_bytes(self) -> bytes:
        api_key_raw = int.to_bytes(self.api_key, 2, "big")
        min_raw = int.to_bytes(self.min_version, 2, "big")
        max_raw = int.to_bytes(self.max_version, 2, "big")
        return api_key_raw + min_raw + max_raw + self.tagged


@api(api_key=18, min_version=0, max_version=4)
def handle_api_version(req: Request) -> Response:
    n = len(API_REGISTRY.versions) + 1
    length_raw = int.to_bytes(n, 1, "big")
    raw = length_raw
    tagged = b"\x00"
    for key, (min_version, max_version) in API_REGISTRY.versions.items():
        api_key_raw = int.to_bytes(key, 2, "big")
        min_raw = int.to_bytes(min_version, 2, "big")
        max_raw = int.to_bytes(max_version, 2, "big")
        raw += api_key_raw + min_raw + max_raw + tagged

    return ApiVersionResponse(corr_id=req.corr_id, err_code=0, body=raw)


@api(api_key=75)
def handle_describe_topic_partitions(req: Request) -> Response:
    print(f"{req.body!r}")
    parser = Parser(req.body)
    client_id_len = parser.parse_int(n=2)
    print("client id len is: ", client_id_len)
    client_id = parser.parse_byte(n=client_id_len)
    print(client_id)
    parser.parse_byte(1)
    topics = parser.parse_compact_array()
    partition_limit = parser.parse_int(n=4)
    cursor = parser.parse_byte(1)
    parser.parse_tagged_fileds()

    return DescribeTopicPartitionsResponse(
        corr_id=req.corr_id, err_code=3, topics=[Topic(name=topic) for topic in topics]
    )
