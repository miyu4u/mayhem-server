use super::{LeaseChange, LeaseRequest, Operation, ResourceSnapshot};
use crate::{StoreError, caller::SessionActor};

impl LeaseRequest<'_> {
    pub fn reads_value(&self) -> bool {
        matches!(self.operation, Operation::Read)
    }

    /// 저장소가 scope/key로 읽은 현재 행을 판정한다. 호출자가 전달한 소유자는 없다.
    pub fn transition(
        self,
        current: Option<ResourceSnapshot>,
    ) -> Result<(ResourceSnapshot, LeaseChange), StoreError> {
        let mut row = match current {
            Some(row) => row,
            None if matches!(self.operation, Operation::Claim { .. }) => ResourceSnapshot {
                resource_key: self.resource_key.to_owned(),
                owner: None,
                owner_principal: None,
                owner_incarnation: None,
                expires_at: None,
                fencing_token: 0,
                last_applied_fencing_token: 0,
                value: None,
                version: 0,
            },
            None if self.reads_value() => return Err(StoreError::NotFound),
            None => return Err(StoreError::LeaseExpired),
        };
        if !self.reads_value() {
            row.value = None;
        }
        let change = match self.operation {
            Operation::Claim { expires_at } => {
                if row.expires_at.is_some_and(|expiry| expiry > self.now_ms) {
                    if row.owner.as_ref() == Some(&self.actor.binding.session_id)
                        && row.owner_principal.as_ref() == Some(self.actor.principal)
                        && row.owner_incarnation == Some(self.actor.binding.incarnation)
                    {
                        return Ok((row, LeaseChange::Unchanged));
                    }
                    return Err(StoreError::LeaseConflict);
                }
                row.fencing_token =
                    increment(row.fencing_token.max(row.last_applied_fencing_token))?;
                row.owner = Some(self.actor.binding.session_id.clone());
                row.owner_principal = Some(self.actor.principal.clone());
                row.owner_incarnation = Some(self.actor.binding.incarnation);
                row.expires_at = Some(expires_at);
                LeaseChange::Claim
            }
            Operation::Renew { token, expires_at } => {
                check_fence(&row, self.actor, token, self.now_ms)?;
                row.expires_at = Some(expires_at);
                LeaseChange::Renew
            }
            Operation::Release { token } => {
                check_fence(&row, self.actor, token, self.now_ms)?;
                row.owner = None;
                row.owner_principal = None;
                row.owner_incarnation = None;
                row.expires_at = None;
                LeaseChange::Release
            }
            Operation::Read => {
                return if row.value.is_some() {
                    Ok((row, LeaseChange::Unchanged))
                } else {
                    Err(StoreError::NotFound)
                };
            }
            Operation::Write { token, value, json } => {
                check_fence(&row, self.actor, token, self.now_ms)?;
                row.last_applied_fencing_token = token;
                row.value = Some(value);
                LeaseChange::Write { json }
            }
        };
        row.version = increment(row.version)?;
        Ok((row, change))
    }
}

fn increment(value: i64) -> Result<i64, StoreError> {
    value.checked_add(1).ok_or(StoreError::CounterOverflow)
}

/// Validate a stored resource snapshot without granting or modifying a lease.
pub fn check_fence(
    row: &ResourceSnapshot,
    actor: SessionActor<'_>,
    token: i64,
    now_ms: i64,
) -> Result<(), StoreError> {
    if row.expires_at.is_none_or(|expiry| expiry <= now_ms) {
        return Err(StoreError::LeaseExpired);
    }
    if row.owner.as_ref() != Some(&actor.binding.session_id)
        || row.owner_principal.as_ref() != Some(actor.principal)
    {
        return Err(StoreError::LeaseOwnerDenied);
    }
    if row.owner_incarnation != Some(actor.binding.incarnation) {
        return Err(StoreError::StaleIncarnation);
    }
    if row.fencing_token != token || token < row.last_applied_fencing_token {
        return Err(StoreError::LeaseExpired);
    }
    Ok(())
}
