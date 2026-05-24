import asyncio
import socket  # noqa: F401


async def handle_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    sz = bytes(4)  # hardcoded
    header = bytes(7)
    resp = sz[-4:] + header[-4:]
    writer.write(resp)

    writer.close()
    await writer.drain()


async def main():
    # You can use print statements as follows for debugging,
    # they'll be visible when running tests.
    print("Logs from your program will appear here!")

    # TODO: Uncomment the code below to pass the first stage
    #

    server = await asyncio.start_server(
        handle_conn, "localhost", 9092, reuse_address=True
    )

    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
