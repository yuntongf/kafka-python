from dataclasses import dataclass, field
from functools import wraps
from typing import Callable

from app import serialize
from app.parse import Parser
from app.serialize import Serializer
from app.topic import Metadata, Topic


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

    def to_bytes(self) -> bytes:
        raw = self.get_msg()

        resp_sz = int.to_bytes(len(raw), length=4, byteorder="big")
        raw = resp_sz + raw

        return raw

    def get_msg(self) -> bytes:
        raise NotImplementedError


@dataclass(kw_only=True)
class ErrorResponse(Response):
    err_code: int

    def get_msg(self) -> bytes:
        serializer = Serializer().integer(self.corr_id, 4).integer(self.err_code, 2)

        return serializer.raw


@dataclass(kw_only=True)
class DescribeTopicPartitionsResponse(Response):
    topics: list[Topic]
    next_cursor: bytes = b"\xff"
    throttle_time_ms: int = 0

    def get_msg(self) -> bytes:
        topics_raw = b"".join(topic.to_bytes() for topic in self.topics)

        serializer = (
            Serializer()
            .integer(self.corr_id, 4)
            .raw_bytes(b"\x00")
            .integer(self.throttle_time_ms, 4)
            .integer(len(self.topics) + 1, 1)
            .raw_bytes(topics_raw)
            .raw_bytes(self.next_cursor)
            .raw_bytes(b"\x00")
        )
        return serializer.raw


@dataclass(kw_only=True)
class FetchResponse(Response):
    err_code: int

    def get_msg(self) -> bytes:
        serializer = Serializer().integer(self.corr_id, 4).integer(self.err_code, 2)
        return serializer.raw


@dataclass(kw_only=True)
class ApiVersionResponse(Response):
    err_code: int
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


@dataclass
class Ctx:
    metadata: Metadata


ApiHandler = Callable[[Request, Ctx], Response]


@dataclass
class ApiRegistry:
    versions: dict[int, tuple[int, int]] = field(default_factory=dict)
    handlers: dict[int, ApiHandler] = field(default_factory=dict)


API_REGISTRY = ApiRegistry()


def api(api_key: int, min_version: int = 0, max_version: int = 0):
    def decorator(fn: ApiHandler):
        @wraps(fn)
        def guarded_fn(req: Request, ctx: Ctx) -> Response:
            mn, mx = API_REGISTRY.versions[api_key]
            if req.api_version < mn or req.api_version > mx:
                return ErrorResponse(corr_id=req.corr_id, err_code=35)
            return fn(req, ctx)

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
def handle_api_version(req: Request, ctx: Ctx) -> Response:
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
def handle_describe_topic_partitions(req: Request, ctx: Ctx) -> Response:
    parser = Parser(req.body)
    client_id_len = parser.parse_int(n=2)
    _ = parser.parse_byte(n=client_id_len)
    parser.parse_byte(1)
    topic_reqs = parser.parse_compact_array()
    _ = parser.parse_int(n=4)  # partition limit
    _ = parser.parse_byte(1)  # cursor
    parser.parse_tagged_fileds()

    return DescribeTopicPartitionsResponse(
        corr_id=req.corr_id, topics=ctx.metadata.get_topics(topic_reqs)
    )


@api(api_key=1, max_version=16)
def handle_fetch(req: Request, ctx: Ctx) -> Response:
    parser = Parser(req.body)

    return FetchResponse(corr_id=req.corr_id, err_code=0)
