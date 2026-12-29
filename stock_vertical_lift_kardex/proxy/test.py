# pylint: disable=W8116
import asyncio
import logging
import socket
import time

_logger = logging.getLogger("kardex.proxy")
logging.basicConfig(level=logging.DEBUG)


class KardexProxyProtocol(asyncio.Protocol):
    def __init__(self, loop, queue):
        _logger.info("Proxy created")
        self.transport = None
        self.buffer = b""
        self.queue = queue
        self.loop = loop

    def connection_made(self, transport):
        _logger.info("Proxy incoming cnx")
        self.transport = transport
        self.buffer = b""

    def data_received(self, data):
        self.buffer += data
        _logger.info("Proxy: received %s", data)
        if len(self.buffer) > 65535:
            # prevent buffer overflow
            self.transport.close()

    def eof_received(self):
        _logger.info("Proxy: received EOF")
        if not self.buffer.endswith(b"\n"):
            # bad format -> close
            self.transport.close()
            return
        data = (
            self.buffer.replace(b"\r\n", b"\n")
            .replace(b"\n", b"\r\n")
            .decode("iso-8859-1", "replace")
        )
        self.loop.create_task(self.queue.put(data))
        self.buffer = b""

    def connection_lost(self, exc):
        self.transport = None
        self.buffer = b""


class KardexClientProtocol(asyncio.Protocol):
    def __init__(self, loop, queue):
        _logger.info("started kardex client")
        self.loop = loop
        self.queue = queue
        self.transport = None
        self.buffer = b""
        self.disconnected = asyncio.Event()

    def connection_made(self, transport):
        self.transport = transport
        _logger.info("connected to kardex server %r", transport)

    async def keepalive(self):
        while True:
            t = int(time.time())
            msg = f"61|ping{t}|SH1-1|0|0||||||||\r\n"
            await self.send_message(msg)
            await asyncio.sleep(5)

    async def send_message(self, message):
        _logger.info("SEND %s", message)
        message = message.encode("iso-8859-1").ljust(1024, b"\0")
        self.transport.write(message)

    async def process_queue(self):
        while True:
            message = await self.queue.get()
            await self.send_message(message)

    def data_received(self, data):
        data = data.replace(b"\0", b"")
        _logger.info("RECV %s", data)
        self.buffer += data

    def connection_lost(self, exc):
        self.disconnected.set()


async def main():
    _logger.info("starting")
    loop = asyncio.get_running_loop()
    loop.set_debug(True)
    queue = asyncio.Queue()
    server = await loop.create_server(
        lambda: KardexProxyProtocol(loop, queue), port=3000, family=socket.AF_INET
    )
    async with server:
        transport, client = await loop.create_connection(
            lambda: KardexClientProtocol(loop, queue), "localhost", 9600
        )
        _logger.info("connected: %s", transport)
        tasks = [
            asyncio.create_task(client.keepalive()),
            asyncio.create_task(client.process_queue()),
        ]
        try:
            await client.disconnected.wait()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            transport.close()


if __name__ == "__main__":
    asyncio.run(main())
