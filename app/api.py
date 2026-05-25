from dataclasses import dataclass, field
from typing import Callable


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
    err_code: int = 0
    body: bytes = b""
    throttle_time_ms: int = 0

    def to_bytes(self) -> bytes:
        corr_id_raw = int.to_bytes(self.corr_id, 4, "big")
        err_code_raw = int.to_bytes(self.err_code, 2, "big")
        throttle_time_ms_raw = int.to_bytes(self.throttle_time_ms, 4, "big")
        tag_buffer = b"\x00"

        msg = corr_id_raw + err_code_raw + self.body + throttle_time_ms_raw + tag_buffer

        resp_sz = int.to_bytes(len(msg), length=4, byteorder="big")
        raw = resp_sz + msg

        return raw


ApiHandler = Callable[[Request], Response]


@dataclass
class ApiRegistry:
    versions: dict[int, tuple[int, int]] = field(default_factory=dict)
    handlers: dict[int, ApiHandler] = field(default_factory=dict)


API_REGISTRY = ApiRegistry()


def api(api_key: int, min_version: int = 0, max_version: int = 0):
    def wrapper(fn: ApiHandler):
        if api_key not in API_REGISTRY.versions:
            API_REGISTRY.versions[api_key] = (min_version, max_version)
            API_REGISTRY.handlers[api_key] = fn

        def wraps(req: Request) -> Response:
            if req.api_key not in API_REGISTRY.versions:
                return Response(corr_id=req.corr_id, err_code=35)
            min_version, max_version = API_REGISTRY.versions[api_key]
            if req.api_version < min_version or req.api_version > max_version:
                return Response(corr_id=req.corr_id, err_code=35)
            return fn(req)

        return wraps

    return wrapper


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

    return Response(corr_id=req.corr_id, err_code=0, body=raw)


@api(api_key=75)
def handle_describe_topic_partitions(req: Request) -> Response:
    return Response(corr_id=req.corr_id, err_code=0)
