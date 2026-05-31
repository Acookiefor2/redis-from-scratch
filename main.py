# main.py
import asyncio
from miniredis.server import MiniRedisServer

if __name__ == '__main__':
    try:
        app = MiniRedisServer()
        asyncio.run(app.serve_forever())
    except KeyboardInterrupt:
        print("\nServer shutting down.")