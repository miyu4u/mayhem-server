use std::fmt;

use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::{BrokerError, StoreError};

/// Private receipt for the one worker that won the persisted execution claim.
pub struct ClaimProof([u8; 32]);

impl ClaimProof {
    pub fn generate() -> Result<Self, StoreError> {
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes).map_err(|_| StoreError::Failure)?;
        Ok(Self(bytes))
    }

    pub fn parse(value: &str) -> Result<Self, BrokerError> {
        if value.len() != 64
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(BrokerError::InvalidInput);
        }
        let mut bytes = [0; 32];
        hex::decode_to_slice(value, &mut bytes).map_err(|_| BrokerError::InvalidInput)?;
        Ok(Self(bytes))
    }

    pub fn digest(&self) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(b"mayhem:turn-claim:v1:");
        digest.update(self.0);
        digest.finalize().into()
    }

    pub fn matches(&self, saved: &[u8]) -> bool {
        bool::from(self.digest().as_slice().ct_eq(saved))
    }

    /// Use only when returning a successful claim to the authorized worker.
    pub fn expose(&self) -> String {
        hex::encode(self.0)
    }
}

impl fmt::Debug for ClaimProof {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ClaimProof([REDACTED])")
    }
}
