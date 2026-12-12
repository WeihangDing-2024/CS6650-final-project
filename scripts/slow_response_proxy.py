"""TCP proxy that holds back some responses, for the retry / idempotency experiment.

  python scripts/slow_response_proxy.py --listen 8090 --target localhost:8081 \
      --delay-s 1.5 --fraction 0.3

Requests go to the Order API at once. The Order API finishes the order and
writes its answer, but for a random `fraction` of responses the proxy waits
`delay-s` before passing the answer on. A client with a shorter timeout gives up
on an order that was in fact made: the "answer lost on the way back" case.

The delay is applied to responses only, so the server never sees the client
leave (the request context is not cancelled, unlike a client timeout sent
straight to the Order API). One HTTP response per request is assumed; the
harness sends one request at a time per connection.
"""

import argparse
import asyncio
import random


async def pipe(reader, writer, delay=None):
    try:
        while data := await reader.read(65536):
            if delay is not None:
                d = delay()
                if d:
                    await asyncio.sleep(d)
            writer.write(data)
            await writer.drain()
    except (ConnectionError, asyncio.CancelledError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--listen", type=int, default=8090)
    ap.add_argument("--target", default="localhost:8081")
    ap.add_argument("--delay-s", type=float, default=1.5)
    ap.add_argument("--fraction", type=float, default=0.3)
    args = ap.parse_args()
    host, port = args.target.rsplit(":", 1)
    stats = {"responses": 0, "delayed": 0}

    def delay():
        stats["responses"] += 1
        if random.random() < args.fraction:
            stats["delayed"] += 1
            return args.delay_s
        return 0

    async def handle(cr, cw):
        try:
            ur, uw = await asyncio.open_connection(host, int(port))
        except OSError:
            cw.close()
            return
        await asyncio.gather(pipe(cr, uw), pipe(ur, cw, delay))

    async def report():
        while True:
            await asyncio.sleep(10)
            print(f"proxy: {stats['responses']} responses, {stats['delayed']} delayed", flush=True)

    async def serve():
        server = await asyncio.start_server(handle, "0.0.0.0", args.listen, backlog=4096)
        print(f"proxy: :{args.listen} -> {args.target}, delay {args.delay_s} s on {args.fraction:.0%} of responses",
              flush=True)
        asyncio.create_task(report())
        async with server:
            await server.serve_forever()

    asyncio.run(serve())


if __name__ == "__main__":
    main()
