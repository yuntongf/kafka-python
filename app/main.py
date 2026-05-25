import asyncio
from dataclasses import dataclass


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

        return (
            corr_id_raw + err_code_raw + self.body + throttle_time_ms_raw + tag_buffer
        )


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


class ApiVersionBody:
    def __init__(self):
        self.entries: list[ApiVersionEntry] = [
            ApiVersionEntry(api_key=18, min_version=0, max_version=4)
        ]

    def to_bytes(self) -> bytes:
        n = len(self.entries) + 1
        length_raw = int.to_bytes(n, 1, "big")
        raw = length_raw
        for e in self.entries:
            raw += e.to_bytes()
        return raw


def handle_request(req: Request) -> Response | None:
    if req.api_key == 18:
        if 0 <= req.api_version <= 4:
            body = ApiVersionBody()
            return Response(corr_id=req.corr_id, err_code=0, body=body.to_bytes())
        else:
            return Response(corr_id=req.corr_id, err_code=35)


async def handle_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    # read request
    while req_sz_raw := await reader.readexactly(4):
        req_sz = int.from_bytes(req_sz_raw, "big")
        msg_raw = await reader.readexactly(req_sz)
        req = await Request.from_bytes(msg_raw)

        # handle request
        resp = handle_request(req)
        if resp is None:
            raise RuntimeError("No response available")

        # build response
        resp_raw = resp.to_bytes()
        resp_sz = int.to_bytes(len(resp_raw), length=4, byteorder="big")
        resp = resp_sz + resp_raw

        writer.write(resp)

    writer.close()
    await writer.wait_closed()


async def main():
    server = await asyncio.start_server(
        handle_conn, "localhost", 9092, reuse_address=True
    )

    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
