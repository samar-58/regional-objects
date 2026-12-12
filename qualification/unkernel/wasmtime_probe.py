"""Probe the pinned kernel's startup ABI up to its first task switch (wasmtime==51.0.0)."""
from collections import Counter
from importlib.metadata import version
import json
import os
from pathlib import Path
import struct
import time

import wasmtime as wasm

KERNEL = Path(__file__).resolve().parents[2] / "guest-shell/node_modules/unkernel/dist/unkernel.wasm"


def sections(data):
    # The initramfs and boot arguments are custom sections of the installed kernel.
    def leb(pos):
        number = 0
        for shift in range(0, 35, 7):
            b = data[pos]
            pos += 1
            number |= (b & 127) << shift
            if b < 128:
                return number, pos
        raise ValueError("invalid section length")

    pos = 8
    while pos < len(data):
        kind = data[pos]
        length, start = leb(pos + 1)
        pos = start + length
        if kind == 0:
            size, name = leb(start)
            yield data[name:name + size], data[name + size:pos]


def probe():
    config = wasm.Config()
    config.consume_fuel = True
    engine = wasm.Engine(config)
    store = wasm.Store(engine)
    store.set_fuel(500_000_000)
    data = KERNEL.read_bytes()
    module = wasm.Module(engine, data)
    boot = dict(sections(data))
    args = [b"vmlinux\0", boot[b"unkernel.cmdline"] + b"\0"]
    initrd = boot[b"unkernel.initrd"]
    memory = wasm.Memory(store, wasm.MemoryType(wasm.Limits(1024, 1024)))
    trace = Counter()
    output = bytearray()
    offset = 0

    def put(addr, fmt, *values):
        memory.write(store, struct.pack("<" + fmt, *values), addr)

    def host(name, *a):
        nonlocal offset
        trace[name] += 1
        if name == "wasm_switch_to":
            # A synchronous return here would falsely resume the outgoing task.
            raise wasm.Trap("probe reached switch")
        if name == "args_sizes_get":
            put(a[0], "I", len(args))
            put(a[1], "I", sum(map(len, args)))
        elif name == "args_get":
            argv, buf = a
            for index, arg in enumerate(args):
                put(argv + index * 4, "I", buf)
                memory.write(store, arg, buf)
                buf += len(arg)
        elif name == "clock_time_get":
            put(a[2], "Q", time.time_ns() if a[0] == 0 else time.monotonic_ns())
        elif name == "random_get":
            memory.write(store, os.urandom(a[1]), a[0])
        elif name == "fd_prestat_get":
            if a[0] != 3:
                return 8
            put(a[1], "II", 0, 1)
        elif name == "path_open":
            if a[0] != 3 or memory.read(store, a[2], a[2] + a[3]) != b"initrd":
                return 44
            put(a[-1], "I", 4)
            offset = 0
        elif name == "fd_filestat_get" and a[0] == 4:
            put(a[1], "16xB7xQQ24x", 4, 1, len(initrd))
        elif name in ("fd_read", "fd_write"):
            fd, iovs, count, result = a
            total = 0
            for index in range(count):
                p = iovs + 8 * index
                addr, size = struct.unpack("<II", memory.read(store, p, p + 8))
                if name == "fd_write" and fd in (1, 2):
                    output.extend(memory.read(store, addr, addr + size))
                    total += size
                elif name == "fd_read" and fd == 4:
                    chunk = initrd[offset:offset + size]
                    memory.write(store, chunk, addr)
                    offset += len(chunk)
                    total += len(chunk)
                else:
                    return 8
            put(result, "I", total)
        elif name == "fd_close" and a[0] == 4:
            return 0
        elif name == "kw_host_jit_caps":
            return 0
        else:
            raise wasm.Trap("unimplemented import: " + name)
        return 0

    def binding(imp):
        if (imp.module, imp.name) == ("env", "memory"):
            return memory
        return wasm.Func(store, imp.type, lambda *args: host(imp.name, *args))

    instance = wasm.Instance(store, module, [binding(i) for i in module.imports])
    exports = instance.exports(store)
    addr = exports["linux_banner"].value(store)
    banner = memory.read(store, addr, addr + 512).split(b"\0")[0].decode().strip()
    try:
        exports["_start"](store)
    except wasm.Trap as trap:
        if trap.message != "probe reached switch":
            raise RuntimeError(f"{trap.message}, trace={trace}, console={output[-400:]!r}") from trap
    else:
        raise RuntimeError("kernel returned without switching tasks")
    return {"wasmtime": version("wasmtime"), "banner": banner,
            "imports": dict(Counter(i.module for i in module.imports)),
            "exports": [i.name for i in module.exports], "guestMiB": 64,
            "initrdBytesRead": offset, "callsBeforeStop": dict(trace),
            "stop": "intentional trap at first wasm_switch_to"}


if __name__ == "__main__":
    print(json.dumps(probe(), indent=2))
