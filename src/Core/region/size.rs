//! How large a new region is when the code doesn't say.

use std::io;

/// Environment variable with the size of a new region when the code doesn't give one: bytes,
/// or a number with `K`, `M` or `G`.
pub const REGION_SIZE_ENV: &str = "DMXP_REGION_SIZE";

const MB: usize = 1024 * 1024;
const DEFAULT_SIZE: usize = 128 * MB;
const MIN_SIZE: usize = MB;

/// `DMXP_REGION_SIZE`, or 128 MB if that is unset or empty. Where all shared memory together is
/// small, as in a container, a quarter of it instead: large messages need room too.
pub fn default_region_size() -> io::Result<usize> {
    match std::env::var(REGION_SIZE_ENV) {
        Ok(size) if !size.is_empty() => parse(&size).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{REGION_SIZE_ENV} must be at least 1M, for example 64M, not {size:?}"),
            )
        }),
        Ok(_) | Err(std::env::VarError::NotPresent) => Ok(size_for(total_shared_memory())),
        Err(err) => Err(io::Error::new(io::ErrorKind::InvalidInput, err)),
    }
}

fn parse(size: &str) -> Option<usize> {
    let (digits, unit) = match size.char_indices().last()? {
        (last, 'k' | 'K') => (&size[..last], 1024),
        (last, 'm' | 'M') => (&size[..last], MB),
        (last, 'g' | 'G') => (&size[..last], 1024 * MB),
        _ => (size, 1),
    };
    let size = digits.parse::<usize>().ok()?.checked_mul(unit)?;
    (size >= MIN_SIZE).then_some(size)
}

fn size_for(total: Option<usize>) -> usize {
    // Whole megabytes, so that it is a multiple of the page size.
    total.map_or(DEFAULT_SIZE, |total| (total / 4 / MB * MB).clamp(MIN_SIZE, DEFAULT_SIZE))
}

/// The size of `/dev/shm`. `None` if there is no such limit or we can't tell.
#[cfg(target_os = "linux")]
fn total_shared_memory() -> Option<usize> {
    // SAFETY: an all-zero `statvfs` is valid; it is only read if the call fills it in.
    let mut stats: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: the path is NUL-terminated and `stats` is writable.
    if unsafe { libc::statvfs(c"/dev/shm".as_ptr(), &mut stats) } != 0 {
        return None;
    }
    // 0 blocks: mounted without a limit.
    usize::try_from(stats.f_blocks as u64 * stats.f_frsize as u64).ok().filter(|&total| total > 0)
}

#[cfg(not(target_os = "linux"))]
fn total_shared_memory() -> Option<usize> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_are_bytes_or_have_a_unit() {
        assert_eq!(parse("1048576"), Some(MB));
        assert_eq!(parse("2048k"), Some(2 * MB));
        assert_eq!(parse("64M"), Some(64 * MB));
        assert_eq!(parse("1G"), Some(1024 * MB));
        for bad in ["", "M", "64MB", "-1", "1.5G", "64 M", "1K", "0", "99999999999G", "64é"] {
            assert_eq!(parse(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn the_default_leaves_room_in_a_small_container() {
        assert_eq!(size_for(None), 128 * MB);
        assert_eq!(size_for(Some(8192 * MB)), 128 * MB);
        assert_eq!(size_for(Some(64 * MB)), 16 * MB, "Docker's default");
        assert_eq!(size_for(Some(67 * MB + 5)), 16 * MB);
        assert_eq!(size_for(Some(MB)), MB);
    }
}
