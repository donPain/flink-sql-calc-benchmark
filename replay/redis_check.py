"""Optional integration check against an isolated Redis service. No external dependencies."""
import asyncio
import os
import uuid
from verify import DAY, SHIFTS, version


async def exercise():
    reader, writer = await asyncio.open_connection(os.getenv("REDIS_HOST", "127.0.0.1"), 6379)
    key = "replay:" + uuid.uuid4().hex
    try:
        for scenario in SHIFTS:
            previous = None
            observed = []
            for start in range(0, DAY, 256):
                commands = []
                for t in range(start, min(start + 256, DAY)):
                    # Single ordered connection. Atomic SET before the GET at each boundary.
                    new = 23 if scenario == "preload" else 0
                    offset = dict(live=30, control=30, split=30, fast=0, late=-10, slow=60, preload=0)[scenario]
                    if scenario != "preload":
                        new = sum(t >= hour * 3600 + offset for hour in range(1, 24))
                    if new != previous:
                        commands.append(f"SET {key} {new} EX 600")
                        previous = new
                    commands.append(f"GET {key}")
                writer.write(("\r\n".join(commands) + "\r\n").encode())
                await writer.drain()
                for command in commands:
                    line = await reader.readline()
                    if command.startswith("SET"):
                        if line != b"+OK\r\n":
                            raise RuntimeError(line)
                    else:
                        if not line.startswith(b"$") or int(line[1:]) < 0:
                            raise RuntimeError(line)
                        observed.append(int(await reader.readline()))
            if observed != [version(t, scenario, "latest") for t in range(DAY)]:
                raise RuntimeError(scenario)
            print(scenario, len(observed), "GETs matched the latest-value model")
    finally:
        writer.write(f"DEL {key}\r\n".encode())
        await writer.drain()
        writer.close()
        await writer.wait_closed()


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(exercise(), timeout=180))
