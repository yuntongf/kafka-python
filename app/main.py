import asyncio
from dataclasses import dataclass


@dataclass
class Msg:
    sz: int
    # request_api_key: int
    # request_api_version: int
    # correlation_id: int
    header: bytes


async def read_msg(reader: asyncio.StreamReader) -> Msg:
    raw_sz = await reader.readexactly(4)
    sz = int.from_bytes(raw_sz, "big")
    header = await reader.readexactly(sz)
    return Msg(sz, header)


async def handle_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    msg = await read_msg(reader)
    corr_id_raw = msg.header[4:8]

    sz = int.to_bytes(0, length=4, byteorder="big")  # hardcoded
    resp = sz + corr_id_raw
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
