use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use super::Auth;
use super::store::InvitationError;
use crate::operator::{Approval, error, identity, valid_identity};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestInvitation {
    account: String,
    grants_invitations: bool,
}

pub(super) fn routes(auth: Arc<Auth>) -> Router {
    Router::new()
        .route("/api/auth/invitations", get(view).post(request))
        .route("/api/auth/invitations/{id}/approve", post(approve))
        .route("/api/auth/invitations/{id}/issue", post(issue))
        .route_layer(axum::middleware::from_fn_with_state(
            auth.clone(),
            super::require_session,
        ))
        .layer(DefaultBodyLimit::max(4096))
        .with_state(auth)
}

async fn view(State(auth): State<Arc<Auth>>, headers: HeaderMap) -> Response {
    let operator = operator(&headers);
    respond(move || auth.store.invitations(&operator)).await
}

async fn request(
    State(auth): State<Arc<Auth>>,
    headers: HeaderMap,
    Json(request): Json<RequestInvitation>,
) -> Response {
    let operator = operator(&headers);
    if !valid_identity(&request.account) {
        return error(StatusCode::BAD_REQUEST, "Enter a valid account ID");
    }
    respond(move || {
        auth.store.request_invitation(
            request.account,
            operator,
            request.grants_invitations,
            auth.invitation_approvals_required,
        )
    })
    .await
}

async fn approve(
    State(auth): State<Arc<Auth>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(approval): Json<Approval>,
) -> Response {
    if !approval.approve {
        return error(StatusCode::BAD_REQUEST, "Confirm the invitation approval");
    }
    let operator = operator(&headers);
    respond(move || auth.store.approve(&id, operator)).await
}

async fn issue(
    State(auth): State<Arc<Auth>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let operator = operator(&headers);
    respond(move || {
        auth.store
            .issue(&id, &operator)
            .map(|code| serde_json::json!({ "code": code }))
    })
    .await
}

fn operator(headers: &HeaderMap) -> String {
    identity(headers).expect("verified session").to_owned()
}

async fn respond<T: Serialize + Send + 'static>(
    operation: impl FnOnce() -> Result<T, InvitationError> + Send + 'static,
) -> Response {
    match tokio::task::spawn_blocking(operation).await {
        Ok(Ok(body)) => Json(body).into_response(),
        Ok(Err(InvitationError::Forbidden)) => {
            error(StatusCode::FORBIDDEN, "Invitation permission required")
        }
        Ok(Err(InvitationError::Missing)) => {
            error(StatusCode::NOT_FOUND, "Invitation request not found")
        }
        Ok(Err(InvitationError::Conflict(message))) => error(StatusCode::CONFLICT, message),
        Ok(Err(InvitationError::Store(cause))) => {
            eprintln!("invitation storage: {cause:#}");
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Invitation storage is unavailable",
            )
        }
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Invitation storage is unavailable",
        ),
    }
}
