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
    err_code: int

    def to_bytes(self) -> bytes:
        corr_id_raw = int.to_bytes(self.corr_id, 4, "big")
        err_code_raw = int.to_bytes(self.err_code, 2, "big")
        return corr_id_raw + err_code_raw


def handle_request(req: Request) -> Response:
    # if req.api_key == 18:
    return Response(corr_id=req.corr_id, err_code=35)


async def handle_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    # read request
    req_sz_raw = await reader.readexactly(4)
    req_sz = int.from_bytes(req_sz_raw, "big")
    msg_raw = await reader.readexactly(req_sz)
    req = await Request.from_bytes(msg_raw)

    # handle request
    resp = handle_request(req)

    # build response
    resp_raw = resp.to_bytes()
    resp_sz = int.to_bytes(len(resp_raw), length=4, byteorder="big")  # hardcoded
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
