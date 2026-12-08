use async_graphql::{InputObject, MaybeUndefined, Result, SimpleObject, StringNumber, ID};
use crate::graphql::crud_resolver::crud_resolver;
use mayhem_common::workspace;
use sea_orm::Set;

use super::conversion::{changed, optional, timestamp};

#[derive(InputObject)]
pub struct CreateWorkspaceInput {
    /// 작업 공간을 식별하는 키.
    pub workspace_key: String,
    /// 표시할 작업 공간 이름.
    pub display_name: Option<String>,
    /// 작업 공간이 실행되는 머신의 이름.
    pub machine_name: Option<String>,
    /// 작업 공간의 현재 작업 디렉터리.
    pub cwd: Option<String>,
}

impl CreateWorkspaceInput {
    pub fn into_model(self) -> Result<workspace::entity::ActiveModel> {
        let now = timestamp()?;
        Ok(workspace::entity::ActiveModel {
            _created_at: Set(now), _updated_at: Set(now),
            workspace_key: Set(self.workspace_key), display_name: Set(self.display_name),
            machine_name: Set(self.machine_name), cwd: Set(self.cwd), ..Default::default()
        })
    }
}

#[derive(InputObject)]
pub struct UpdateWorkspaceInput {
    /// 작업 공간을 식별하는 키.
    pub workspace_key: Option<String>,
    /// 표시할 작업 공간 이름.
    pub display_name: MaybeUndefined<String>,
    /// 작업 공간이 실행되는 머신의 이름.
    pub machine_name: MaybeUndefined<String>,
    /// 작업 공간의 현재 작업 디렉터리.
    pub cwd: MaybeUndefined<String>,
}

impl UpdateWorkspaceInput {
    pub fn into_model(self) -> Result<workspace::entity::ActiveModel> {
        Ok(workspace::entity::ActiveModel {
            _updated_at: Set(timestamp()?),
            workspace_key: changed(self.workspace_key, Ok)?,
            display_name: optional(self.display_name, Ok)?, machine_name: optional(self.machine_name, Ok)?,
            cwd: optional(self.cwd, Ok)?, ..Default::default()
        })
    }
}

#[derive(Clone, Debug, SimpleObject)]
pub struct Workspace {
    /// 작업 공간의 식별자.
    pub id: ID,
    /// 생성 시각의 Unix 밀리초.
    pub created_at: StringNumber<i64>,
    /// 마지막 수정 시각의 Unix 밀리초.
    pub updated_at: StringNumber<i64>,
    /// 작업 공간의 변경 버전.
    pub version: StringNumber<i64>,
    /// 작업 공간을 식별하는 키.
    pub workspace_key: String,
    /// 표시할 작업 공간 이름.
    pub display_name: Option<String>,
    /// 작업 공간이 실행되는 머신의 이름.
    pub machine_name: Option<String>,
    /// 작업 공간의 현재 작업 디렉터리.
    pub cwd: Option<String>,
}

impl From<workspace::entity::Model> for Workspace {
    fn from(model: workspace::entity::Model) -> Self {
        Self {
            id: ID(model.id.to_string()),
            created_at: StringNumber(model._created_at),
            updated_at: StringNumber(model._updated_at),
            version: StringNumber(model._version),
            workspace_key: model.workspace_key,
            display_name: model.display_name,
            machine_name: model.machine_name,
            cwd: model.cwd,
        }
    }
}

crud_resolver! {
    Workspace, workspace::service::WorkspaceService;
    WorkspaceQuery { workspace, workspaces }
    WorkspaceMutation {
        create_workspace(CreateWorkspaceInput),
        update_workspace(UpdateWorkspaceInput),
        delete_workspace,
    }
}
