from dataclasses import dataclass, field

from app.parse import Parser
from app.serialize import Serializer

TOPIC_RECORD = 2
PARTITION_RECORD = 3
# bytes between the batchLength field and the recordsCount field in a v2 record batch:
# partitionLeaderEpoch(4) + magic(1) + crc(4) + attributes(2) + lastOffsetDelta(4)
# + baseTimestamp(8) + maxTimestamp(8) + producerId(8) + producerEpoch(2) + baseSequence(4)
RECORD_BATCH_HEADER_MIDDLE = 45


@dataclass
class Partition:
    # error_code	INT16	Error code (0 for valid partitions)
    # partition_index	INT32	The partition ID
    # leader_id	INT32	The broker ID hosting this partition
    # leader_epoch	INT32	The leader epoch
    # replica_nodes	COMPACT_ARRAY	Array of replica broker IDs
    # isr_nodes	COMPACT_ARRAY	Array of in-sync replica broker IDs
    # eligible_leader_replicas	COMPACT_ARRAY	Array of eligible leader replica broker IDs
    # last_known_elr	COMPACT_ARRAY	Array of last known eligible leader replicas
    # offline_replicas	COMPACT_ARRAY	Array of offline replica broker IDs
    # TAG_BUFFER	TAGGED_FIELDS	Tagged fields

    err_code: int
    partition_index: int
    leader_id: int
    leader_epock: int
    replica_nodes: list
    isr_nodes: list
    eligible_leader_replicas: list
    last_known_elr: list
    offline_replicas: list

    def to_bytes(self) -> bytes:
        serializer = (
            Serializer()
            .integer(self.err_code, 2)
            .integer(self.partition_index, 4)
            .integer(self.leader_id, 4)
            .integer(self.leader_epock, 4)
            .compact_int32_array(self.replica_nodes)
            .compact_int32_array(self.isr_nodes)
            .compact_int32_array(self.eligible_leader_replicas)
            .compact_int32_array(self.last_known_elr)
            .compact_int32_array(self.offline_replicas)
            .raw_bytes(b"\x00")  # tagged fields
        )
        return serializer.raw


@dataclass(order=True)
class Topic:
    # in file
    name: str
    topic_id: bytes = field(default=int.to_bytes(0, 16, "big"), compare=False)
    # not in topic record file
    err_code: int = field(default=0, compare=False)
    is_internal: bool = field(default=False, compare=False)
    partitions: list[Partition] = field(default_factory=list, compare=False)
    topic_authorized_operations: int = field(default=0, compare=False)

    def to_bytes(self) -> bytes:
        partitions_raw = int.to_bytes(len(self.partitions) + 1, 1, "big")
        for partition in self.partitions:
            partitions_raw += partition.to_bytes()

        serializer = (
            Serializer()
            .integer(self.err_code, 2)
            .string(self.name)
            .raw_bytes(self.topic_id)
            .integer(int(self.is_internal), 1)
            .raw_bytes(partitions_raw)
            .integer(self.topic_authorized_operations, 4)
            .raw_bytes(b"\x00")  # tagged fields
        )
        return serializer.raw


@dataclass
class Metadata:
    topics: dict[str, Topic]

    @classmethod
    def from_file(cls, file_path: str) -> "Metadata":
        with open(file_path, "rb") as f:
            raw = f.read()

        parser = Parser(raw)
        topics_by_id: dict[bytes, Topic] = {}

        while parser.has_more():
            parser.parse_byte(8)  # base offset
            parser.parse_int(n=4)  # batch length
            parser.parse_byte(RECORD_BATCH_HEADER_MIDDLE)  # mid-header
            records_count = parser.parse_int(n=4)

            for _ in range(records_count):
                parser.signed_varint()  # record length
                parser.parse_byte(1)  # attributes
                parser.signed_varint()  # timestamp delta
                parser.signed_varint()  # offset delta

                key_len = parser.signed_varint()
                if key_len > 0:
                    parser.parse_byte(key_len)

                value_len = parser.signed_varint()
                value_raw = parser.parse_byte(value_len) if value_len > 0 else b""
                _parse_metadata_record(value_raw, topics_by_id)

                headers_count = parser.unsigned_varint()
                for _ in range(headers_count):
                    h_key_len = parser.signed_varint()
                    if h_key_len > 0:
                        parser.parse_byte(h_key_len)
                    h_val_len = parser.signed_varint()
                    if h_val_len > 0:
                        parser.parse_byte(h_val_len)

        return cls(topics={t.name: t for t in topics_by_id.values()})

    def get_topics(self, topic_req: list[str]) -> list[Topic]:
        res = []
        for req in topic_req:
            if req in self.topics:
                res.append(self.topics[req])
            else:
                res.append(Topic(name=req, err_code=3))
        res.sort()
        return res


def _parse_metadata_record(value: bytes, topics_by_id: dict[bytes, "Topic"]) -> None:
    if not value:
        return
    p = Parser(value)
    p.parse_int(n=1)  # frame version
    record_type = p.parse_int(n=1)
    p.parse_int(n=1)  # record version

    if record_type == TOPIC_RECORD:
        name = p.parse_compact_string()
        topic_id = p.uuid()
        p.parse_tagged_fileds()
        topics_by_id[topic_id] = Topic(name=name, topic_id=topic_id)
        return

    if record_type == PARTITION_RECORD:
        partition_index = p.parse_int(n=4)
        topic_id = p.uuid()
        replicas = p.parse_compact_int32_array()
        isr = p.parse_compact_int32_array()
        p.parse_compact_int32_array()  # removing replicas
        p.parse_compact_int32_array()  # adding replicas
        leader_id = p.parse_int(n=4)
        leader_epoch = p.parse_int(n=4)
        p.parse_int(n=4)  # partition epoch
        p.parse_compact_uuid_array()  # directories
        p.parse_tagged_fileds()

        partition = Partition(
            err_code=0,
            partition_index=partition_index,
            leader_id=leader_id,
            leader_epock=leader_epoch,
            replica_nodes=replicas,
            isr_nodes=isr,
            eligible_leader_replicas=[],
            last_known_elr=[],
            offline_replicas=[],
        )
        topic = topics_by_id.get(topic_id)
        if topic is not None:
            topic.partitions.append(partition)
