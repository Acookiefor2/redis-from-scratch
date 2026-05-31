# miniredis/server.py
import asyncio
from typing import Optional, List
from .protocol import (
    encode_simple_string, encode_error, encode_bulk_bytes, 
    encode_integer
)
from .storage import Datastore
from .aof import AofManager

class MiniRedisServer:
    def __init__(self, host: str = '127.0.0.1', port: int = 6379):
        self.host = host
        self.port = port
        self.db = Datastore()
        self.aof = AofManager()

    async def read_resp_array(self, reader: asyncio.StreamReader) -> Optional[List[bytes]]:
        """Parses incoming stream chunks into raw RESP array tokens safely."""
        try:
            line = await reader.readline()
            if not line or line[0:1] != b'*':
                return None
            
            num_args = int(line[1:-2])
            args = []
            for _ in range(num_args):
                arg_len_line = await reader.readline()
                arg_len = int(arg_len_line[1:-2])
                arg_data = await reader.readexactly(arg_len + 2)
                args.append(arg_data[:-2])
            return args
        except (ValueError, IndexError, asyncio.IncompleteReadError):
            return None

    async def run_bg_rewrite(self):
        """Triggers compaction out-of-band without degrading network event loop latency."""
        print("🧹 Starting Background AOF Compaction...")
        success = await self.aof.trigger_rewrite(self.db._store, self.db._expires)
        if success:
            print("✅ AOF compaction complete. History optimized!")
        else:
            print("⚠️ AOF compaction rejected: An engine rewrite is already running.")

    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        """Asynchronous client connection multiplexing loop handler."""
        try:
            while True:
                command_args = await self.read_resp_array(reader)
                if not command_args:
                    break

                command = command_args[0].upper()
                
                # --- BINARY-SAFE COMMAND ROUTER ---
                
                if command == b'HELLO':
                    writer.write(encode_error(b"NOPROTO RESP3 negotiation not supported."))
                
                elif command == b'PING':
                    writer.write(encode_simple_string(b"PONG"))
                
                elif command == b'ECHO' and len(command_args) == 2:
                    writer.write(encode_bulk_bytes(command_args[1]))
                
                elif command == b'SET' and len(command_args) >= 3:
                    key, value = command_args[1], command_args[2]
                    px = None
                    if len(command_args) == 5 and command_args[3].upper() == b'PX':
                        try:
                            px = int(command_args[4])
                        except ValueError:
                            writer.write(encode_error(b"value is not an integer or out of range"))
                            continue
                            
                    self.db.set(key, value, px)
                    writer.write(encode_simple_string(b"OK"))
                    await self.aof.append(command_args)
                
                elif command == b'GET' and len(command_args) == 2:
                    val = self.db.get(command_args[1])
                    writer.write(encode_bulk_bytes(val))
                
                elif command == b'DEL' and len(command_args) >= 2:
                    deleted_count = sum(self.db.delete(k) for k in command_args[1:])
                    writer.write(encode_integer(deleted_count))
                    await self.aof.append(command_args)
                
                elif command == b'BGREWRITEAOF':
                    # Fire-and-forget task scheduled on the loop; returns immediate confirmation to client
                    asyncio.create_task(self.run_bg_rewrite())
                    writer.write(encode_simple_string(b"Background saving started"))
                
                else:
                    writer.write(encode_error(b"unknown command"))
                
                await writer.drain()
        except ConnectionResetError:
            pass
        finally:
            writer.close()
            await writer.wait_closed()

    async def serve_forever(self):
        """Initializes and runs the core network loop instance."""
        # 1. Recovery Stage: Rebuild data dictionary before accepting connections
        self.aof.load_and_replay(self.db)
        
        # 2. Execution Stage: Bind port and loop network traffic handlers
        server = await asyncio.start_server(self.handle_client, self.host, self.port)
        print(f"🚀 Mini Redis running on {self.host}:{self.port} (IOCP + AOF + Binary Safe)")
        async with server:
            await server.serve_forever()