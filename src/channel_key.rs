//! Which channel a program means.

use std::fmt;
use std::io;

use crate::MPMC::Buffer::layout::{MAX_CHANNELS, MAX_CHANNEL_NAME};

/// A channel's name, or its number (0 to 255).
///
/// A name has 1 to 64 bytes, no control characters and no white space at its ends. Text of only
/// ASCII digits means that number, so `"7"` is the same as `7`. A key that breaks these rules is
/// reported when it is used.
///
/// ```
/// use dmxp::ChannelKey;
/// assert_eq!(ChannelKey::from("7"), ChannelKey::from(7));
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ChannelKey(Key);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Key {
    Number(u32),
    Name(String),
    /// What was given, and what is wrong with it.
    Invalid(String, &'static str),
}

/// A key that follows the rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ValidKey<'a> {
    Number(u32),
    Name(&'a str),
}

const BAD_NUMBER: &str = "a channel number must be 0 to 255";

impl ChannelKey {
    /// Fails with `InvalidInput` if the key breaks the rules.
    pub(crate) fn check(&self) -> io::Result<ValidKey<'_>> {
        match &self.0 {
            Key::Number(number) => Ok(ValidKey::Number(*number)),
            Key::Name(name) => Ok(ValidKey::Name(name)),
            Key::Invalid(given, rule) => {
                Err(io::Error::new(io::ErrorKind::InvalidInput, format!("{rule}, not {given}")))
            }
        }
    }

    pub(crate) fn name(&self) -> Option<&str> {
        match &self.0 {
            Key::Name(name) => Some(name),
            _ => None,
        }
    }
}

/// The rule that `name` breaks, if any. Also decides whether what is in shared memory is a name.
pub(crate) fn broken_rule(name: &str) -> Option<&'static str> {
    if name.is_empty() || name.len() > MAX_CHANNEL_NAME {
        Some("a channel name must have 1 to 64 bytes")
    } else if name.chars().any(char::is_control) {
        Some("a channel name must not have control characters")
    } else if name.trim() != name {
        Some("a channel name must not start or end with white space")
    } else if is_number(name) {
        Some("a channel name must not be a number")
    } else {
        None
    }
}

fn is_number(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

impl From<u32> for ChannelKey {
    fn from(number: u32) -> Self {
        Self(match number {
            0..MAX => Key::Number(number),
            _ => Key::Invalid(number.to_string(), BAD_NUMBER),
        })
    }
}

const MAX: u32 = MAX_CHANNELS as u32;

impl From<i32> for ChannelKey {
    fn from(number: i32) -> Self {
        match u32::try_from(number) {
            Ok(number) => number.into(),
            Err(_) => Self(Key::Invalid(number.to_string(), BAD_NUMBER)),
        }
    }
}

impl From<String> for ChannelKey {
    fn from(text: String) -> Self {
        if is_number(&text) {
            return match text.parse::<u32>() {
                Ok(number) => number.into(),
                Err(_) => Self(Key::Invalid(text, BAD_NUMBER)),
            };
        }
        Self(match broken_rule(&text) {
            None => Key::Name(text),
            Some(rule) => Key::Invalid(format!("{text:?}"), rule),
        })
    }
}

impl From<&str> for ChannelKey {
    fn from(text: &str) -> Self {
        text.to_owned().into()
    }
}

/// A number as it is, and a name in quotes.
impl fmt::Display for ChannelKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Key::Number(number) => write!(f, "{number}"),
            Key::Name(name) => write!(f, "{name:?}"),
            Key::Invalid(given, _) => f.write_str(given),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digits_are_a_number_and_anything_else_a_name() {
        for (text, number) in [("0", 0), ("7", 7), ("007", 7), ("255", 255)] {
            assert_eq!(ChannelKey::from(text).check().unwrap(), ValidKey::Number(number), "{text}");
            assert_eq!(ChannelKey::from(text), ChannelKey::from(number));
        }
        let longest = "é".repeat(32);
        for name in ["jobs", "7a", "-7", "+7", "a b", "1.5", "٣", "日本", &longest] {
            assert_eq!(ChannelKey::from(name).check().unwrap(), ValidKey::Name(name));
            assert_eq!(ChannelKey::from(name.to_string()).name(), Some(name));
        }
        assert_eq!(ChannelKey::from(7).check().unwrap(), ValidKey::Number(7));
    }

    #[test]
    fn a_bad_key_says_what_is_wrong() {
        let too_long = "é".repeat(33);
        for (text, rule) in [
            ("", "1 to 64 bytes"),
            (&*too_long, "1 to 64 bytes"),
            ("a\0b", "control"),
            ("a\nb", "control"),
            ("\u{85}", "control"),
            (" a", "white space"),
            ("a\u{a0}", "white space"),
            ("256", "0 to 255"),
            ("99999999999999999999", "0 to 255"),
        ] {
            let err = ChannelKey::from(text).check().unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
            assert!(err.to_string().contains(rule), "{err}");
        }
        for key in [ChannelKey::from(-1), ChannelKey::from(256u32), ChannelKey::from(i32::MAX)] {
            assert!(key.check().unwrap_err().to_string().contains("0 to 255"));
        }
    }

    #[test]
    fn errors_can_show_a_key() {
        assert_eq!(ChannelKey::from(7).to_string(), "7");
        assert_eq!(ChannelKey::from("jobs").to_string(), "\"jobs\"");
        assert_eq!(ChannelKey::from(-7).to_string(), "-7");
    }
}
