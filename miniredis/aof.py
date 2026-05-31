# miniredis/aof.py
import os
import asyncio
import time
from typing import List, Dict
from .protocol import serialize_to_resp_array
from .storage import Datastore

class AofManager:
    def __init__(self, filename: str = "appendonly.aof"):
        self.filename = filename
        self._is_rewriting = False
        self._live_mutation_buffer: List[bytes] = []

    def _write_sync(self, target_file: str, data: bytes, mode: str):
        """Thread-safe blocking file worker."""
        with open(target_file, mode) as f:
            f.write(data)
            f.flush()

    async def append(self, args: List[bytes]):
        """Logs a write command to disk, or buffers it if a rewrite is active."""
        resp_data = serialize_to_resp_array(args)
        
        if self._is_rewriting:
            # Catch new mutations occurring concurrently while the disk thread spins
            self._live_mutation_buffer.append(resp_data)
        else:
            # Standard path: directly offload to the background logging thread
            await asyncio.to_thread(self._write_sync, self.filename, resp_data, "ab")

    async def trigger_rewrite(self, store: Dict[bytes, bytes], expires: Dict[bytes, float]) -> bool:
        """Executes non-blocking log compaction via snapshot tracking."""
        if self._is_rewriting:
            return False  # Guard against parallel rewrite invocations
        
        self._is_rewriting = True
        self._live_mutation_buffer = []
        temp_filename = self.filename + ".tmp"
        
        # 1. Take a point-in-time snapshot of the dictionary (executed instantly in loop)
        snapshot_payload = b""
        now = time.time()
        for key, value in store.items():
            if key in expires and now > expires[key]:
                continue
                
            args = [b"SET", key, value]
            if key in expires:
                px = int((expires[key] - now) * 1000)
                if px > 0:
                    args.extend([b"PX", str(px).encode()])
            snapshot_payload += serialize_to_resp_array(args)
            
        try:
            # 2. Write the snapshot payload to the temp file in the background thread
            await asyncio.to_thread(self._write_sync, temp_filename, snapshot_payload, "wb")
            
            # 3. Append mutations that accumulated during the disk I/O step
            if self._live_mutation_buffer:
                buffered_data = b"".join(self._live_mutation_buffer)
                await asyncio.to_thread(self._write_sync, temp_filename, buffered_data, "ab")
            
            # 4. Atomic OS replacement swap
            os.replace(temp_filename, self.filename)
            return True
        finally:
            self._is_rewriting = False
            self._live_mutation_buffer = []

    def load_and_replay(self, db: Datastore) -> int:
        """Reads AOF sequentially on startup to reconstruct state using exact byte lengths."""
        if not os.path.exists(self.filename):
            return 0

        print("🔄 Found AOF file. Replaying binary-safe log...")
        commands_replayed = 0
        
        with open(self.filename, "rb") as f:
            while True:
                line = f.readline()
                if not line:
                    break
                
                if line.startswith(b'*'):
                    num_args = int(line[1:-2])
                    args = []
                    for _ in range(num_args):
                        len_line = f.readline()
                        if not len_line.startswith(b'$'):
                            raise ValueError("Corrupt AOF: Expected bulk string marker")
                        
                        arg_len = int(len_line[1:-2])
                        arg_data = f.read(arg_len)
                        f.read(2)  # Consume trailing \r\n safely
                        args.append(arg_data)
                    
                    command = args[0].upper()
                    if command == b'SET':
                        px = None
                        if len(args) == 5 and args[3].upper() == b'PX':
                            px = int(args[4])
                        db.set(args[1], args[2], px)
                    elif command == b'DEL':
                        for k in args[1:]:
                            db.delete(k)
                    
                    commands_replayed += 1
                    
        print(f"✅ Successfully replayed {commands_replayed} write commands.")
        return commands_replayed