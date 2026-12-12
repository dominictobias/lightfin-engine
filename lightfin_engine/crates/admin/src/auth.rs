mod invitations;
mod store;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ml_dsa::{MlDsa65, Signature, Verifier, VerifyingKey};
use rusqlite::TransactionBehavior;
use serde::{Deserialize, Serialize};

use crate::database::Database;
use crate::operator::{error, valid_identity};
use store::{Account, Store, valid_invitation};

const CHALLENGE_BYTES: usize = 32;
const CHALLENGE_TTL: Duration = Duration::from_secs(120);
const SESSION_TTL: Duration = Duration::from_secs(8 * 60 * 60);
const SESSION_COOKIE: &str = "__Host-lightfin-session";
const LOGIN_COOKIE: &str = "__Host-lightfin-login";
const RECOVERY_CODES: usize = 3;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    origin: String,
    #[serde(default = "default_invitation_approvals")]
    invitation_approvals_required: usize,
}

fn default_invitation_approvals() -> usize {
    1
}

pub(super) fn bootstrap(database: Database, account: &str) -> Result<String> {
    Store(database).bootstrap(account)
}

pub(super) fn revoke(database: Database, account: &str) -> Result<()> {
    Store(database).revoke(account)
}

pub(super) struct Auth {
    origin: String,
    store: Store,
    state: Mutex<Volatile>,
    invitation_approvals_required: usize,
}

#[derive(Default)]
struct Volatile {
    challenges: HashMap<String, Challenge>,
    sessions: HashMap<String, Session>,
}

struct Challenge {
    login_cookie: String,
    request: Begin,
    message: String,
    expires: Instant,
}

#[derive(Clone)]
struct Session {
    account: String,
    generation: String,
    expires: Instant,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Purpose {
    SignIn,
    Setup,
    Enroll,
    Recover,
}

impl Purpose {
    fn name(self) -> &'static str {
        match self {
            Self::SignIn => "sign_in",
            Self::Setup => "setup",
            Self::Enroll => "enroll",
            Self::Recover => "recover",
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Begin {
    account: String,
    purpose: Purpose,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicKeys {
    sign_in: String,
    recovery: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Replacement {
    keys: PublicKeys,
    sign_in_proof: String,
    recovery_proofs: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Complete {
    id: String,
    signature: Option<String>,
    invitation: Option<String>,
    setup_code: Option<String>,
    replacement: Option<Replacement>,
}

#[derive(Serialize)]
struct AuthView {
    enabled: bool,
    account: Option<String>,
    setup_required: bool,
}

impl Auth {
    pub(super) fn open(config: Config, database: Database) -> Result<Arc<Self>> {
        let origin: Uri = config.origin.parse()?;
        ensure!(
            origin.scheme_str() == Some("https")
                && origin
                    .authority()
                    .is_some_and(|authority| !authority.as_str().contains('@'))
                && origin
                    .path_and_query()
                    .is_none_or(|path| path.as_str() == "/")
                && config.origin == format!("https://{}", origin.authority().expect("authority")),
            "local account origin must be an HTTPS origin without a trailing slash"
        );
        let store = Store(database);
        store.prepare_setup()?;
        Ok(Arc::new(Self {
            origin: config.origin,
            store,
            state: Mutex::default(),
            invitation_approvals_required: config.invitation_approvals_required,
        }))
    }

    fn same_origin(&self, headers: &HeaderMap) -> bool {
        headers
            .get(header::ORIGIN)
            .is_some_and(|origin| origin == self.origin.as_str())
    }

    async fn account(self: &Arc<Self>, headers: &HeaderMap) -> Option<String> {
        let token = cookie(headers, SESSION_COOKIE)?;
        let session = self
            .state
            .lock()
            .expect("auth state")
            .sessions
            .get(token)?
            .clone();
        if session.expires <= Instant::now() {
            return None;
        }
        let auth = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            match auth
                .store
                .generation_matches(&session.account, &session.generation)
            {
                Ok(matches) => matches.then_some(session.account),
                Err(error) => {
                    eprintln!("reading local account: {error:#}");
                    None
                }
            }
        })
        .await
        .ok()
        .flatten()
    }

    fn complete(&self, challenge: Challenge, request: Complete) -> Result<Option<String>> {
        let Begin { account, purpose } = challenge.request;
        let mut connection = self.store.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing = Store::read_account(&transaction, &account)?;
        let generation = match (purpose, existing) {
            (Purpose::SignIn, Some(Account::Active { generation, keys }))
                if verify(
                    &keys.sign_in,
                    &challenge.message,
                    request.signature.as_deref().unwrap_or_default(),
                ) =>
            {
                generation
            }
            (Purpose::Setup, _) => {
                if !Store::valid_setup_code(
                    &transaction,
                    request.setup_code.as_deref().unwrap_or_default(),
                )? {
                    return Ok(None);
                }
                let Some(replacement) =
                    verified_replacement(&challenge.message, request.replacement)
                else {
                    return Ok(None);
                };
                Store::create_first_account(&transaction, &account)?;
                Store::activate(&transaction, &account, replacement)?
            }
            (
                Purpose::Enroll,
                Some(Account::Invited {
                    hash,
                    expires_at_ms,
                }),
            ) if valid_invitation(
                &hash,
                expires_at_ms,
                request.invitation.as_deref().unwrap_or_default(),
            ) =>
            {
                let Some(replacement) =
                    verified_replacement(&challenge.message, request.replacement)
                else {
                    return Ok(None);
                };
                Store::activate(&transaction, &account, replacement)?
            }
            (Purpose::Recover, Some(Account::Active { keys, .. })) => {
                let Some(replacement) = request.replacement else {
                    return Ok(None);
                };
                let message = replacement_message(&challenge.message, &replacement.keys);
                if !keys.recovery.iter().any(|key| {
                    verify(
                        key,
                        &message,
                        request.signature.as_deref().unwrap_or_default(),
                    )
                }) {
                    return Ok(None);
                }
                let Some(replacement) = verified_replacement(&challenge.message, Some(replacement))
                else {
                    return Ok(None);
                };
                Store::activate(&transaction, &account, replacement)?
            }
            _ => return Ok(None),
        };
        let token = random_token()?;
        let now = Instant::now();
        let mut state = self.state.lock().expect("auth state");
        // Publish a session only after the account update commits. Keep the
        // session lock from the commit through replacement to preserve order.
        transaction.commit()?;
        state
            .sessions
            .retain(|_, session| session.expires > now && session.account != account);
        state.sessions.insert(
            token.clone(),
            Session {
                account,
                generation,
                expires: now + SESSION_TTL,
            },
        );
        Ok(Some(token))
    }
}

fn replacement_message(challenge: &str, keys: &PublicKeys) -> String {
    format!(
        "{challenge}\n{}\n{}",
        keys.sign_in,
        keys.recovery.join("\n")
    )
}

fn verified_replacement(challenge: &str, replacement: Option<Replacement>) -> Option<PublicKeys> {
    let Replacement {
        keys,
        sign_in_proof,
        recovery_proofs,
    } = replacement?;
    let message = replacement_message(challenge, &keys);
    (keys.recovery.len() == RECOVERY_CODES
        && recovery_proofs.len() == RECOVERY_CODES
        && keys
            .recovery
            .iter()
            .chain([&keys.sign_in])
            .collect::<HashSet<_>>()
            .len()
            == RECOVERY_CODES + 1
        && verify(&keys.sign_in, &message, &sign_in_proof)
        && keys
            .recovery
            .iter()
            .zip(recovery_proofs)
            .all(|(key, proof)| verify(key, &message, &proof)))
    .then_some(keys)
}

fn verify(key: &str, message: &str, signature: &str) -> bool {
    let (Ok(key), Ok(signature)) = (
        URL_SAFE_NO_PAD.decode(key),
        URL_SAFE_NO_PAD.decode(signature),
    ) else {
        return false;
    };
    let (Ok(key), Ok(signature)) = (
        key.as_slice().try_into(),
        Signature::<MlDsa65>::try_from(signature.as_slice()),
    ) else {
        return false;
    };
    VerifyingKey::<MlDsa65>::decode(key)
        .verify(message.as_bytes(), &signature)
        .is_ok()
}

fn random_token() -> Result<String> {
    let mut bytes = [0; CHALLENGE_BYTES];
    getrandom::fill(&mut bytes).context("OS randomness unavailable")?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn cookie<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut values = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .filter_map(|(key, value)| (key == name).then_some(value));
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

fn set_cookie(name: &str, value: &str, ttl: Duration) -> String {
    format!(
        "{name}={value}; Path=/; Max-Age={}; Secure; HttpOnly; SameSite=Strict",
        ttl.as_secs()
    )
}

pub(super) fn routes(auth: Option<Arc<Auth>>) -> Router {
    let router = Router::new()
        .route("/api/auth", get(view))
        .route("/api/auth/challenge", post(begin))
        .route("/api/auth/complete", post(complete))
        .route("/api/auth/logout", post(logout))
        .layer(DefaultBodyLimit::max(40 * 1024))
        .with_state(auth.clone());
    match auth {
        Some(auth) => router.merge(invitations::routes(auth)),
        None => router,
    }
}

async fn view(State(auth): State<Option<Arc<Auth>>>, headers: HeaderMap) -> Response {
    let enabled = auth.is_some();
    let (account, setup_required) = match auth {
        Some(auth) => {
            let account = auth.account(&headers).await;
            let setup_required = if account.is_some() {
                false
            } else {
                match tokio::task::spawn_blocking(move || auth.store.setup_required()).await {
                    Ok(Ok(required)) => required,
                    _ => {
                        return error(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "Could not read setup status",
                        );
                    }
                }
            };
            (account, setup_required)
        }
        None => (None, false),
    };
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(AuthView {
            enabled,
            account,
            setup_required,
        }),
    )
        .into_response()
}

pub(super) async fn require_session(
    State(auth): State<Arc<Auth>>,
    mut request: Request,
    next: Next,
) -> Response {
    if !matches!(*request.method(), Method::GET | Method::HEAD)
        && !auth.same_origin(request.headers())
    {
        return error(StatusCode::FORBIDDEN, "Same-origin request required");
    }
    let Some(account) = auth.account(request.headers()).await else {
        return error(StatusCode::UNAUTHORIZED, "Sign in to Lightfin");
    };
    request.headers_mut().insert(
        "x-lightfin-operator",
        HeaderValue::from_str(&account).expect("account ID"),
    );
    let mut response = next.run(request).await;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

pub(super) async fn security_headers(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'",
        ),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

async fn begin(
    State(auth): State<Option<Arc<Auth>>>,
    headers: HeaderMap,
    Json(request): Json<Begin>,
) -> Response {
    let Some(auth) = auth.filter(|auth| auth.same_origin(&headers)) else {
        return error(
            StatusCode::FORBIDDEN,
            "Local sign-in requires a same-origin request",
        );
    };
    if !valid_identity(&request.account) {
        return error(StatusCode::BAD_REQUEST, "Enter a valid account ID");
    }
    let (Ok(id), Ok(login_cookie)) = (random_token(), random_token()) else {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Could not create a challenge",
        );
    };
    let message = format!(
        "Lightfin admin login v1\n{}\n{}\n{}\n{id}",
        auth.origin,
        request.purpose.name(),
        request.account
    );
    let now = Instant::now();
    let previous_cookie = cookie(&headers, LOGIN_COOKIE);
    let mut state = auth.state.lock().expect("auth state");
    state.challenges.retain(|_, challenge| {
        challenge.expires > now && Some(challenge.login_cookie.as_str()) != previous_cookie
    });
    if state.challenges.len() >= 512 {
        return error(StatusCode::TOO_MANY_REQUESTS, "Try again in a moment");
    }
    state.challenges.insert(
        id.clone(),
        Challenge {
            login_cookie: login_cookie.clone(),
            request,
            message: message.clone(),
            expires: now + CHALLENGE_TTL,
        },
    );
    (
        [
            (header::CACHE_CONTROL, "no-store".to_owned()),
            (
                header::SET_COOKIE,
                set_cookie(LOGIN_COOKIE, &login_cookie, CHALLENGE_TTL),
            ),
        ],
        Json(serde_json::json!({ "id": id, "message": message })),
    )
        .into_response()
}

async fn complete(
    State(auth): State<Option<Arc<Auth>>>,
    headers: HeaderMap,
    Json(request): Json<Complete>,
) -> Response {
    let Some(auth) = auth.filter(|auth| auth.same_origin(&headers)) else {
        return error(
            StatusCode::FORBIDDEN,
            "Local sign-in requires a same-origin request",
        );
    };
    let challenge = {
        let mut state = auth.state.lock().expect("auth state");
        if state.challenges.get(&request.id).is_none_or(|challenge| {
            challenge.expires <= Instant::now()
                || Some(challenge.login_cookie.as_str()) != cookie(&headers, LOGIN_COOKIE)
        }) {
            return error(
                StatusCode::UNAUTHORIZED,
                "Sign-in challenge expired or invalid",
            );
        }
        state
            .challenges
            .remove(&request.id)
            .expect("checked challenge")
    };
    match tokio::task::spawn_blocking(move || auth.complete(challenge, request)).await {
        Ok(Ok(Some(token))) => (
            StatusCode::NO_CONTENT,
            [
                (header::CACHE_CONTROL, "no-store".to_owned()),
                (
                    header::SET_COOKIE,
                    set_cookie(SESSION_COOKIE, &token, SESSION_TTL),
                ),
            ],
        )
            .into_response(),
        Ok(Ok(None)) => error(
            StatusCode::UNAUTHORIZED,
            "The credentials could not be verified",
        ),
        Ok(Err(cause)) => {
            eprintln!("updating local account: {cause:#}");
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Could not update the account",
            )
        }
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Could not verify the credentials",
        ),
    }
}

async fn logout(State(auth): State<Option<Arc<Auth>>>, headers: HeaderMap) -> Response {
    let Some(auth) = auth.filter(|auth| auth.same_origin(&headers)) else {
        return error(
            StatusCode::FORBIDDEN,
            "Local sign-in requires a same-origin request",
        );
    };
    if let Some(token) = cookie(&headers, SESSION_COOKIE) {
        auth.state
            .lock()
            .expect("auth state")
            .sessions
            .remove(token);
    }
    (
        StatusCode::NO_CONTENT,
        [(
            header::SET_COOKIE,
            set_cookie(SESSION_COOKIE, "", Duration::ZERO),
        )],
    )
        .into_response()
}
