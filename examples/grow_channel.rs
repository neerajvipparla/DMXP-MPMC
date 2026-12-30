//! Give a channel of the region named by `DMXP_REGION`, or the default one, at least
//! `CAPACITY` slots, while programs use it: `grow_channel CHANNEL CAPACITY`.

use dmxp_mpmc::Core::alloc::SharedMemoryAllocator;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let parsed = match args.as_slice() {
        [channel, capacity] => channel
            .parse::<u32>()
            .ok()
            .zip(capacity.parse::<usize>().ok()),
        _ => None,
    };
    let Some((channel, capacity)) = parsed else {
        eprintln!("usage: grow_channel CHANNEL CAPACITY");
        std::process::exit(2);
    };
    let result = SharedMemoryAllocator::attach(0)
        .and_then(|allocator| allocator.grow_channel(channel, capacity));
    match result {
        Ok(slots) => println!("channel {channel} now has {slots} slots"),
        Err(err) => {
            println!("refused: {err}");
            std::process::exit(1);
        }
    }
}
