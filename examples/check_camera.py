"""Check the documented edit of the published Foxglove camera recording."""
import argparse
from dataclasses import replace
from hashlib import file_digest
from itertools import zip_longest
from pathlib import Path

from mcap.reader import NonSeekingReader, SeekingReader

SOURCE_SHA256 = "26c6067e082ff112eee89e890bb2410bc9f8ae9ddf567bcdfe1d313da376f99c"
NEW_TOPIC = "sensors/front/camera_jpeg"


def expected_channel(channel):
    return replace(channel, topic=NEW_TOPIC) if channel.id == 1 else channel


def compare_messages(source, candidate, reader_class, log_order, topics=(None, None)):
    with source.open("rb") as original, candidate.open("rb") as edited:
        before = reader_class(original, validate_crcs=True)
        after = reader_class(edited, validate_crcs=True)
        left = before.iter_messages(topics=topics[0], log_time_order=log_order)
        right = after.iter_messages(topics=topics[1], log_time_order=log_order)
        count = payload = 0
        for a, b in zip_longest(left, right):
            if a is None or b is None:
                raise ValueError("Message counts differ")
            schema, channel, message = a
            if b != (schema, expected_channel(channel), message):
                raise ValueError(f"Message or declaration differs at position {count}")
            count += 1
            payload += len(message.data)
    return count, payload


def check_file(source, candidate, check_chunks):
    with source.open("rb") as original, candidate.open("rb") as edited:
        before = SeekingReader(original, validate_crcs=True).get_summary()
        after = SeekingReader(edited, validate_crcs=True).get_summary()
        if not (before and after and before.chunk_indexes and after.chunk_indexes):
            raise ValueError("Both recordings must have chunk indexes")
        channels = {key: expected_channel(ch) for key, ch in before.channels.items()}
        if after.channels != channels or after.schemas != before.schemas:
            raise ValueError("Summary declarations differ")
        if check_chunks:
            changed = []
            for index, (a, b) in enumerate(zip(before.chunk_indexes, after.chunk_indexes, strict=True)):
                original.seek(a.chunk_start_offset)
                edited.seek(b.chunk_start_offset)
                if original.read(a.chunk_length) != edited.read(b.chunk_length):
                    changed.append(index)
            if changed != [0] or len(before.chunk_indexes) != 242:
                raise ValueError(f"Unexpected changed chunks {changed}")
    for reader, log_order in ((NonSeekingReader, False), (SeekingReader, False), (SeekingReader, True)):
        if compare_messages(source, candidate, reader, log_order) != (381, 5_952_322):
            raise ValueError("Unexpected total message or payload count")
    for key, channel in before.channels.items():
        topics = (channel.topic, channels[key].topic)
        count, _ = compare_messages(source, candidate, SeekingReader, True, topics)
        if count != before.statistics.channel_message_counts[key]:
            raise ValueError(f"Unexpected message count on channel {key}")
    print(f"{candidate.name}: 381 messages and 5952322 payload bytes matched")
    if check_chunks:
        print("241 of 242 complete chunk records matched byte for byte")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("edited", type=Path)
    parser.add_argument("native_save", type=Path, nargs="?")
    args = parser.parse_args()
    with args.source.open("rb") as stream:
        if file_digest(stream, "sha256").hexdigest() != SOURCE_SHA256:
            parser.error("Source SHA-256 does not match the published camera recording")
    check_file(args.source, args.edited, True)
    if args.native_save is not None:
        check_file(args.source, args.native_save, False)
