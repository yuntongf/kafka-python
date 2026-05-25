import asyncio

from app.api import API_REGISTRY, Ctx, ErrorResponse, Request
from app.topic import Metadata

PARTITION_RECORD_FILE_PATH = (
    "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log"
)


async def main():
    metadata = Metadata.from_file(PARTITION_RECORD_FILE_PATH)
    ctx = Ctx(metadata)

    async def handle_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        while req_sz_raw := await reader.readexactly(4):
            req_sz = int.from_bytes(req_sz_raw, "big")
            msg_raw = await reader.readexactly(req_sz)

            req = await Request.from_bytes(msg_raw)

            if req.api_key not in API_REGISTRY.handlers:
                resp = ErrorResponse(corr_id=req.corr_id, err_code=35)
            else:
                resp = API_REGISTRY.handlers[req.api_key](req, ctx)

            writer.write(resp.to_bytes())

        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(
        handle_conn, "localhost", 9092, reuse_address=True
    )

    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
