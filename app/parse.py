class Parser:
    def __init__(self, raw):
        self._cursor = 0
        self._raw = raw

    def _next(self, n: int) -> bytes:
        res = self._raw[self._cursor : self._cursor + n]
        self._cursor += n
        return res

    def parse_byte(self, n: int) -> bytes:
        raw = self._next(n)
        return raw

    def parse_int(self, n: int = 1) -> int:
        n = int.from_bytes(self._next(n), "big")
        return n

    def parse_compact_string(self) -> str:
        n = self.parse_int() - 1
        str_raw = self._next(n)
        return str_raw.decode()

    def parse_tagged_fileds(self):
        self._next(1)

    def parse_compact_array(self) -> list:
        n = self.parse_int() - 1
        arr = []
        for _ in range(n):
            member = self.parse_compact_string()
            arr.append(member)
            self.parse_tagged_fileds()
        return arr

    def has_more(self) -> bool:
        return self._cursor < len(self._raw)

    def uuid(self) -> bytes:
        return self._next(16)

    def unsigned_varint(self) -> int:
        result = 0
        shift = 0
        while True:
            b = self._raw[self._cursor]
            self._cursor += 1
            result |= (b & 0x7F) << shift
            if not (b & 0x80):
                return result
            shift += 7

    def signed_varint(self) -> int:
        n = self.unsigned_varint()
        return (n >> 1) ^ -(n & 1)

    def parse_compact_int32_array(self) -> list[int]:
        n = self.unsigned_varint() - 1
        return [self.parse_int(n=4) for _ in range(n)]

    def parse_compact_uuid_array(self) -> list[bytes]:
        n = self.unsigned_varint() - 1
        return [self.uuid() for _ in range(n)]
