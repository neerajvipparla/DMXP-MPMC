//! Delete the region named by `DMXP_REGION`, or the default one, with all its messages.
//!
//! Refuses while a live process has it open, unless given `force`. `tests_py/feature.py` uses it.

use dmxp_mpmc::Core::region::{Region, RegionName};

fn main() {
    let force = std::env::args().nth(1).as_deref() == Some("force");
    let result = RegionName::from_env().and_then(|name| Region::reset_named(&name, force));
    match result {
        Ok(()) => println!("reset ok"),
        Err(err) => {
            println!("refused: {err}");
            std::process::exit(1);
        }
    }
}
