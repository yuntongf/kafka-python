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
        print("parsed raw: ", raw)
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
            print("parsed a string ", member)
            arr.append(member)
            self.parse_tagged_fileds()
        return arr
