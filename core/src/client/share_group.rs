//! MQTT 5 shared-subscription group name (`$share/<group>/…`).
//!
//! [`ShareGroup`] is the validated `<ShareName>` carrier used by the
//! subscription builder's `.shared(group)` method. It is a runtime value
//! (deployment configuration, like a Kafka consumer-group id), so it parses
//! from a string; validation happens once, in the constructor, so a
//! `ShareGroup` is always wire-legal and every downstream use (the wire-filter
//! prefix, the per-pattern store) is infallible.

use std::str::FromStr;

use arcstr::ArcStr;

/// A validated MQTT 5 shared-subscription group name — the `<ShareName>` in
/// `$share/<ShareName>/<filter>`.
///
/// Constructing a `ShareGroup` validates it against the spec
/// ([MQTT-4.8.2-1..2]): it must be non-empty and must not contain `/`, `+`,
/// `#` (nor NUL, which MQTT strings forbid globally). A `ShareGroup` value is
/// therefore always wire-legal. Cheap to clone (an [`ArcStr`] inside), so a
/// config-parsed group can be shared around by value.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ShareGroup(ArcStr);

impl ShareGroup {
	/// The bare group name (without the `$share/` prefix).
	pub fn as_str(&self) -> &str {
		self.0.as_str()
	}

	/// Validate a candidate share-group name per [MQTT-4.8.2-1..2].
	fn validate(s: &str) -> Result<(), ShareGroupError> {
		if s.is_empty() {
			return Err(ShareGroupError::Empty);
		}
		if let Some(ch) =
			s.chars().find(|&c| matches!(c, '/' | '+' | '#' | '\0'))
		{
			return Err(ShareGroupError::IllegalCharacter { ch });
		}
		Ok(())
	}
}

impl TryFrom<&str> for ShareGroup {
	type Error = ShareGroupError;

	fn try_from(s: &str) -> Result<Self, Self::Error> {
		Self::validate(s)?;
		Ok(Self(ArcStr::from(s)))
	}
}

impl TryFrom<String> for ShareGroup {
	type Error = ShareGroupError;

	fn try_from(s: String) -> Result<Self, Self::Error> {
		Self::validate(&s)?;
		Ok(Self(ArcStr::from(s.as_str())))
	}
}

impl FromStr for ShareGroup {
	type Err = ShareGroupError;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		Self::try_from(s)
	}
}

/// Infallible clone-by-reference, so a pre-validated `&ShareGroup` satisfies
/// the `impl TryInto<ShareGroup>` bound on `.shared(..)` without re-validating.
impl From<&ShareGroup> for ShareGroup {
	fn from(group: &ShareGroup) -> Self {
		group.clone()
	}
}

impl std::fmt::Display for ShareGroup {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(self.as_str())
	}
}

/// Error validating a [`ShareGroup`] name.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ShareGroupError {
	/// The name was empty; a ShareName must be at least one character
	/// ([MQTT-4.8.2-1]).
	#[error("share-group name must not be empty")]
	Empty,

	/// The name contained a character forbidden in a ShareName — one of `/`,
	/// `+`, `#` ([MQTT-4.8.2-2]).
	#[error(
		"share-group name must not contain '{ch}' (forbidden by MQTT-4.8.2-2)"
	)]
	IllegalCharacter {
		/// The offending character.
		ch: char,
	},
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn valid_group_parses() {
		let g: ShareGroup = "workers".parse().unwrap();
		assert_eq!(g.as_str(), "workers");
		assert_eq!(g.to_string(), "workers");
	}

	#[test]
	fn empty_group_rejected() {
		assert_eq!("".parse::<ShareGroup>(), Err(ShareGroupError::Empty));
	}

	#[test]
	fn wildcard_and_separator_chars_rejected() {
		for (input, ch) in [
			("a/b", '/'),
			("a+b", '+'),
			("a#b", '#'),
			("+", '+'),
			("#", '#'),
		] {
			assert_eq!(
				input.parse::<ShareGroup>(),
				Err(ShareGroupError::IllegalCharacter { ch }),
				"input {input:?}"
			);
		}
	}

	#[test]
	fn utf8_group_accepted() {
		// UTF-8 is free in Rust strings; the spec only forbids `/`, `+`, `#`.
		let g: ShareGroup = "воркери".parse().unwrap();
		assert_eq!(g.as_str(), "воркери");
	}

	#[test]
	fn from_ref_is_infallible_clone() {
		let g: ShareGroup = "workers".parse().unwrap();
		assert_eq!(ShareGroup::from(&g), g);
	}

	#[test]
	fn try_from_string_and_str_agree() {
		let from_str = ShareGroup::try_from("workers").unwrap();
		let from_string = ShareGroup::try_from("workers".to_string()).unwrap();
		assert_eq!(from_str, from_string);
	}
}
