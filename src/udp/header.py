from struct import calcsize, pack, unpack

HEADER_FORMAT = "!HH"
HEADER_SIZE = calcsize(HEADER_FORMAT)


class Header:

    def build(self, data: bytes) -> bytes:
        lenght = len(data)
        checksum = self.checksum(data)
        return pack(HEADER_FORMAT, lenght, checksum)

    def data(self, packet: bytes) -> bytes:
        return packet[HEADER_SIZE:]

    def checksum(self, data: bytes) -> int:
        return sum(data) & 0xFFFF

    def valid(self, packet: bytes) -> bool:
        header, data = packet[:HEADER_SIZE], packet[HEADER_SIZE:]
        expected_length, expected_checksum = unpack(HEADER_FORMAT, header)
        return len(data) == expected_length and self.checksum(data) == expected_checksum