from dataclasses import dataclass


@dataclass
class Serializer:
    raw: bytes = b""

    def integer(self, n: int, num_bytes: int) -> "Serializer":
        content = int.to_bytes(n, num_bytes, "big")
        return Serializer(self.raw + content)

    def string(self, content: str) -> "Serializer":
        content_raw = content.encode()
        n = len(content_raw) + 1
        length_raw = int.to_bytes(n, 1, "big")
        return Serializer(self.raw + length_raw + content_raw)

    def raw_bytes(self, content: bytes):
        return Serializer(self.raw + content)

    def compact_int32_array(self, arr: list[int]) -> "Serializer":
        length_raw = int.to_bytes(len(arr) + 1, 1, "big")
        items_raw = b"".join(int.to_bytes(x, 4, "big") for x in arr)
        return Serializer(self.raw + length_raw + items_raw)
