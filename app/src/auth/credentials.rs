use std::{
    collections::HashSet,
    fmt,
    fs::File,
    io::{BufReader, Read},
    path::Path,
    sync::Arc,
};

use axum::http::{HeaderMap, header::AUTHORIZATION};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use super::policy::{AuthenticatedCaller, ScopeGrant};

const MAX_FILE_BYTES: u64 = 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialFile {
    credentials: Vec<CredentialInput>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialInput {
    token: String,
    principal: String,
    grants: Vec<ScopeGrant>,
}

#[derive(Debug)]
pub enum CredentialError {
    Read,
    NotRegularFile,
    Permissions,
    InvalidDocument,
}

impl fmt::Display for CredentialError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Read => "could not read the credential file",
            Self::NotRegularFile => "the credential path is not a regular file",
            Self::Permissions => "the credential file grants group or other permissions",
            Self::InvalidDocument => "invalid credential document",
        })
    }
}

impl std::error::Error for CredentialError {}

struct Entry {
    digest: [u8; 32],
    caller: Arc<AuthenticatedCaller>,
}

pub struct Credentials {
    entries: Vec<Entry>,
}

impl Credentials {
    pub fn load(path: &Path) -> Result<Self, CredentialError> {
        let file = File::open(path).map_err(|_| CredentialError::Read)?;
        let metadata = file.metadata().map_err(|_| CredentialError::Read)?;
        if !metadata.is_file() {
            return Err(CredentialError::NotRegularFile);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            if metadata.permissions().mode() & 0o077 != 0 {
                return Err(CredentialError::Permissions);
            }
        }

        let mut reader = BufReader::new(file.take(MAX_FILE_BYTES + 1));
        // Serde 진단에는 입력 값이 포함될 수 있으므로 오류 종류만 전달한다.
        let document: CredentialFile = serde_json::from_reader(&mut reader).map_err(|error| {
            if error.is_io() {
                CredentialError::Read
            } else {
                CredentialError::InvalidDocument
            }
        })?;
        if reader.into_inner().limit() == 0 || document.credentials.is_empty() {
            return Err(CredentialError::InvalidDocument);
        }

        let mut entries = Vec::with_capacity(document.credentials.len());
        let mut seen = HashSet::with_capacity(document.credentials.len());
        for input in document.credentials {
            if !is_bearer_token(input.token.as_bytes()) {
                return Err(CredentialError::InvalidDocument);
            }
            let digest = token_digest(input.token.as_bytes());
            if !seen.insert(digest) {
                return Err(CredentialError::InvalidDocument);
            }
            let caller = AuthenticatedCaller::from_grants(input.principal, input.grants)
                .ok_or(CredentialError::InvalidDocument)?;
            entries.push(Entry {
                digest,
                caller: Arc::new(caller),
            });
        }
        Ok(Self { entries })
    }

    pub fn authenticate(&self, headers: &HeaderMap) -> Option<Arc<AuthenticatedCaller>> {
        let digest = token_digest(bearer_token(headers)?);
        let mut caller = None;
        for entry in &self.entries {
            if bool::from(entry.digest.as_slice().ct_eq(digest.as_slice())) {
                caller = Some(&entry.caller);
            }
        }
        caller.cloned()
    }
}

fn bearer_token(headers: &HeaderMap) -> Option<&[u8]> {
    let mut headers = headers.get_all(AUTHORIZATION).iter();
    let header = headers.next()?.as_bytes();
    if headers.next().is_some() {
        return None;
    }
    let separator = header.iter().position(|&byte| byte == b' ')?;
    let (scheme, mut token) = header.split_at(separator);
    if !scheme.eq_ignore_ascii_case(b"Bearer") {
        return None;
    }
    while let Some(remainder) = token.strip_prefix(b" ") {
        token = remainder;
    }
    is_bearer_token(token).then_some(token)
}

fn is_bearer_token(token: &[u8]) -> bool {
    let end = token
        .iter()
        .position(|&byte| byte == b'=')
        .unwrap_or(token.len());
    let (value, padding) = token.split_at(end);
    !value.is_empty()
        && value.iter().all(|&byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b'+' | b'/')
        })
        && padding.iter().all(|&byte| byte == b'=')
}

fn token_digest(token: &[u8]) -> [u8; 32] {
    Sha256::digest(token).into()
}
