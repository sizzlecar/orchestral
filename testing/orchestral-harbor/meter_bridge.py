"""Forward one isolated network namespace's loopback port to one metering socket."""

import asyncio
import contextlib
import sys


async def pump(source, destination):
    while data := await source.read(64 * 1024):
        destination.write(data)
        await destination.drain()
    destination.write_eof()


async def relay(reader, writer, socket_path):
    upstream = None
    try:
        async with asyncio.timeout(125):
            other, upstream = await asyncio.open_unix_connection(socket_path)
            async with asyncio.TaskGroup() as group:
                upload = group.create_task(pump(reader, upstream))
                await pump(other, writer)
                upload.cancel()
    except* (OSError, TimeoutError, ConnectionError):
        pass
    finally:
        for stream in [writer, upstream]:
            if stream is not None:
                stream.close()
                with contextlib.suppress(OSError):
                    await stream.wait_closed()


async def main(path, port):
    async def handle(reader, writer):
        await relay(reader, writer, path)

    async with await asyncio.start_server(handle, "127.0.0.1", port) as server:
        print("READY", flush=True)
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], int(sys.argv[2])))
