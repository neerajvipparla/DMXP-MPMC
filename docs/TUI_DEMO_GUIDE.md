# Terminal monitor

`dmxp-tui` shows the channels of a region, with their names, and the use of its large-message store.
It reads the region named by `DMXP_REGION`, or the default one, and waits until it exists.

```sh
cargo run -p dmxp-tui
```

To have something to watch, run the demo in another terminal. It uses channels 0 to 3 and
sends messages of 100 bytes, 5 MB, 20 MB and 30 MB:

```sh
cargo run --release --example tui_demo
```

The demo asks for a 256 MB region, which counts only if it creates it.

Keys: up and down select a channel, `p` pauses, `g` shows the graph, `q` quits.
