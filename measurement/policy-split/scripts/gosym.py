#!/usr/bin/env python3
"""gosym.py: function names for addresses of a stripped Go binary (go1.18+), read from its .gopclntab.

hotelReservation's service binaries are built without a symbol table (-s), so perf prints their user frames as
"[unknown]". Go keeps its own function table (.gopclntab, what the runtime uses for stack traces) in every binary;
this reads it and maps an address to the function that contains it, as `go tool addr2line` would.

    import gosym; t = gosym.Table('/path/to/geo'); t.lookup(0xaa76a9) -> 'google.golang.org/grpc.(*Server).handleStream'
"""
import bisect, struct, sys

from elftools.elf.elffile import ELFFile


class Table:
    def __init__(self, path):
        with open(path, 'rb') as f:
            elf = ELFFile(f)
            sec = elf.get_section_by_name('.gopclntab')
            if sec is None:
                raise ValueError(f'{path}: no .gopclntab')
            data = sec.data()
        magic = struct.unpack_from('<I', data, 0)[0]
        if magic not in (0xfffffff0, 0xfffffff1):           # go1.18-1.19, go1.20+
            raise ValueError(f'{path}: pclntab magic {magic:#x} not supported')
        ptr = data[7]
        word = '<Q' if ptr == 8 else '<I'
        rd = lambda off: struct.unpack_from(word, data, 8 + off * ptr)[0]
        nfunc, text_start = rd(0), rd(2)
        funcname_off, pcln_off = rd(3), rd(7)
        functab = pcln_off
        self.entries, self.names = [], []
        for i in range(nfunc):
            entry_off, func_off = struct.unpack_from('<II', data, functab + i * 8)
            name_off = struct.unpack_from('<i', data, functab + func_off + 4)[0]
            s = funcname_off + name_off
            e = data.index(b'\0', s)
            self.entries.append(text_start + entry_off)
            self.names.append(data[s:e].decode('utf-8', 'replace'))
        # the end of the last function
        self.end = text_start + struct.unpack_from('<I', data, functab + nfunc * 8)[0]

    def lookup(self, addr):
        if not self.entries or addr < self.entries[0] or addr >= self.end:
            return None
        return self.names[bisect.bisect_right(self.entries, addr) - 1]


if __name__ == '__main__':
    t = Table(sys.argv[1])
    for a in sys.argv[2:]:
        print(a, t.lookup(int(a, 16)))
