# Replay the camera check

The Foxglove community camera demo contains `demo_2023-11-18_06-06-59.mcap`. The ZIP SHA-256 is `287d2f24bdd3bca4cb92949c7cbd76a439c06af83c640bb6f1ff5f7503d8e9ea`. The extracted recording SHA-256 is `26c6067e082ff112eee89e890bb2410bc9f8ae9ddf567bcdfe1d313da376f99c`. Put that recording in the repository root for the commands below. The separate 2,260-byte synthetic `two-topics.mcap` distributed here comes from the Go test fixture. [Download the published camera recording](https://github.com/foxglove/community/files/13400734/demo_2023-11-18_06-06-59.zip)

With the official MCAP CLI on your path, run the following from the repository root. The verification used `mcap` 0.4.0, its Rust reader/writer 0.25.1 and the Python SDK 1.6.0. `check_camera.py` requires Python 3.11 or later.

```console
go run . demo_2023-11-18_06-06-59.mcap jpeg-renamed.mcap 1 camera_jpeg sensors/front/camera_jpeg
mcap doctor demo_2023-11-18_06-06-59.mcap
mcap doctor jpeg-renamed.mcap
mcap filter jpeg-renamed.mcap --order preserve --compression zstd -o native-save.mcap
mcap doctor native-save.mcap
python -m pip install mcap==1.6.0
python examples/check_camera.py demo_2023-11-18_06-06-59.mcap jpeg-renamed.mcap native-save.mcap
```

The three doctor runs exited successfully with no diagnostics. The independent comparison reads every message sequentially, by index in file order, by index in timestamp order and once per topic. It checks both clocks, sequence, channel ID, payload and declarations. It also compares the complete on-disk chunk records before and after the direct edit. The camera recording has 190 JPEG messages, 190 H.264 messages and one pose message. Only the first chunk contains the selected declaration.
