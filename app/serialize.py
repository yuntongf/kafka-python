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
