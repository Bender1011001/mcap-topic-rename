# mcap-topic-rename

Rename one topic in an indexed MCAP recording. Give the command the numeric channel ID and its current topic. It writes a new file, updates the indexes and preserves complete chunk records that do not contain the selected declaration.

## Try the included example

On Windows x64, extract the Windows release ZIP and run the command below. The bundled four-message recording uses channels `0` and `7`. The original log and publish timestamps differ, and the old topic text also occurs in message payloads and metadata.

```powershell
.\mcap-topic-rename.exe examples/two-topics.mcap renamed.mcap 0 camera/main camera/front
```

The JSON receipt reports four messages, two edited chunks and two byte-identical chunks. If you have the official MCAP CLI, inspect the output with `mcap list channels renamed.mcap` and `mcap doctor renamed.mcap`. The example deliberately repeats its schema and channel declaration across chunks. Doctor 0.4.0 reports the same two duplicate-declaration warnings on the original and renamed example and exits successfully on both. [MCAP CLI](https://mcap.dev/guides/cli)

To build and run from source, use Go 1.25 or later on a 64-bit host. The following commands run from the repository root.

```console
go test ./...
go run . examples/two-topics.mcap renamed.mcap 0 camera/main camera/front
```

## Use your own recording

```console
mcap list channels original.mcap
mcap-topic-rename original.mcap output.mcap CHANNEL_ID OLD_TOPIC NEW_TOPIC
mcap doctor output.mcap
```

Use a completed recording and a new output path on a filesystem that supports hard links. Both topic names must be nonempty, different UTF-8 strings. The new topic may contain up to 65,535 encoded bytes. The command declines stale selectors, another channel using either requested name, targets with no messages and existing destinations. It stages the output in the destination directory and publishes it after checking the records and indexes. A successful command writes a JSON receipt to stdout. An error returns a nonzero exit code and writes a diagnostic to stderr.

## Supported files

The editor handles MCAP v0 recordings with an empty header profile, chunked messages, complete message and chunk indexes, grouped summary offsets and repeated data/summary declarations. Chunks may use Zstandard or no compression. It checks enabled chunk, data and summary CRCs and updates every affected index. Message channel IDs, sequence numbers, log and publish timestamps, payloads, schemas and channel metadata are preserved. Strings inside message payloads or metadata can legitimately equal the old topic. [MCAP format](https://mcap.dev/spec)

The input limit is 8 GiB. The grouped summary and each expanded chunk may be up to 64 MiB. The sequential reader accepts up to one million top-level data records, each at most 70 MiB. Named profiles (including ROS 1 and ROS 2), LZ4, attachments, auxiliary metadata records, unchunked messages and unsupported or inconsistent indexes cause a refusal. The numeric size limits describe inputs the reader can inspect; actual acceptance depends on the file layout.

On a published three-channel camera recording, one JPEG topic rename preserved 241 of 242 complete chunk records. An independent SDK reader matched all 381 messages, both timestamps, numeric IDs, sequences and 5,952,322 payload bytes, including after a fresh save by the official MCAP CLI. [Camera source and replay](examples/README.md)

The project code and generated example use the MIT license. The Windows binary includes the Go runtime and third-party modules under their respective licenses. [Project license](LICENSE) · [Third-party notices](THIRD_PARTY_NOTICES.txt)
