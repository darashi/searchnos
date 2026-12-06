use anyhow::{Context, anyhow};
use std::str::FromStr;

pub const DEFAULT_FETCH_KINDS: [u16; 9] = [
    0,     // metadata
    1,     // text note
    5,     // event deletion
    30023, // long-form text note
    40,    // channel creation
    41,    // channel metadata
    42,    // channel message
    43,    // channel hide message
    44,    // channel mute user
];

/// Relay URLs that a client connection accepts: `ws://` or `wss://`.
pub fn parse_src_relays(values: &[String]) -> anyhow::Result<Vec<String>> {
    let mut relays = Vec::new();
    for raw in values {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        nostrwire::client::Connection::new(trimmed, [0; 32])
            .with_context(|| format!("invalid relay url '{}'", trimmed))?;
        relays.push(trimmed.to_owned());
    }
    Ok(relays)
}

pub fn parse_fetch_kinds(values: &[String]) -> anyhow::Result<Vec<u16>> {
    let mut kinds = Vec::new();
    for raw in values {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let kind = trimmed
            .parse()
            .map_err(|err| anyhow!("invalid fetch kind '{}': {}", trimmed, err))?;
        kinds.push(kind);
    }
    Ok(kinds)
}

/// A public key given as 64 hex characters or as an `npub` (NIP-19).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublicKeyArg([u8; 32]);

impl PublicKeyArg {
    pub fn into_bytes(self) -> [u8; 32] {
        self.0
    }
}

impl FromStr for PublicKeyArg {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> anyhow::Result<Self> {
        if let Some(bytes) = nostrwire::hex::decode::<32>(value) {
            return Ok(Self(bytes));
        }
        let (hrp, data) = bech32::decode(value).context("expected hex or npub public key")?;
        if hrp.as_str() != "npub" {
            return Err(anyhow!("expected npub, got {}", hrp.as_str()));
        }
        let bytes = data
            .try_into()
            .map_err(|_| anyhow!("npub must encode 32 bytes"))?;
        Ok(Self(bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_key_accepts_hex_and_npub() {
        // NIP-19 example.
        let hex = "3bf0c63fcb93463407af97a5e5ee64fa883d107ef9e558472c4eb9aaaefa459d";
        let npub = "npub180cvv07tjdrrgpa0j7j7tmnyl2yr6yr7l8j4s3evf6u64th6gkwsyjh6w6";
        let expected = PublicKeyArg(nostrwire::hex::decode(hex).unwrap());
        assert_eq!(hex.parse::<PublicKeyArg>().unwrap(), expected);
        assert_eq!(npub.parse::<PublicKeyArg>().unwrap(), expected);
        assert!("nsec1xyz".parse::<PublicKeyArg>().is_err());
    }
}
