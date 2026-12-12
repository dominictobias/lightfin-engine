use ml_dsa::{Keypair, Seed, Signer, SigningKey};

use super::*;

fn seed() -> Seed {
    let mut seed = Seed::default();
    getrandom::fill(&mut seed).unwrap();
    seed
}

fn sign(seed: &Seed, message: &str) -> String {
    let key = SigningKey::<MlDsa65>::from_seed(seed);
    URL_SAFE_NO_PAD.encode(key.sign(message.as_bytes()).encode())
}

fn public_key(seed: &Seed) -> String {
    let key = SigningKey::<MlDsa65>::from_seed(seed);
    URL_SAFE_NO_PAD.encode(key.verifying_key().encode())
}

fn public_keys(primary: &Seed, recovery: &[Seed; RECOVERY_CODES]) -> PublicKeys {
    PublicKeys {
        sign_in: public_key(primary),
        recovery: recovery.iter().map(public_key).collect(),
    }
}

fn replacement(challenge: &str, primary: &Seed, recovery: &[Seed; RECOVERY_CODES]) -> Replacement {
    let keys = public_keys(primary, recovery);
    let message = replacement_message(challenge, &keys);
    Replacement {
        keys,
        sign_in_proof: sign(primary, &message),
        recovery_proofs: recovery.iter().map(|key| sign(key, &message)).collect(),
    }
}

fn session_headers(token: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::COOKIE,
        format!("{SESSION_COOKIE}={token}").parse().unwrap(),
    );
    headers
}

fn private_dir() -> Result<tempfile::TempDir> {
    let dir = tempfile::tempdir()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(dir)
}

fn activate(store: &Store, account: &str, keys: PublicKeys) -> Result<()> {
    let mut connection = store.connection()?;
    let transaction = connection.transaction()?;
    Store::activate(&transaction, account, keys)?;
    transaction.commit()?;
    Ok(())
}

#[test]
fn first_setup_rotates_and_consumes_the_code_in_the_account_transaction() -> Result<()> {
    let dir = private_dir()?;
    let database = Database::open(dir.path(), None)?;
    let config = || Config {
        origin: "https://ops.example.com".into(),
        invitation_approvals_required: 1,
    };
    let path = dir.path().join("setup-code");
    let invitation = bootstrap(database.clone(), "old-admin")?;
    drop(Auth::open(config(), database.clone())?);
    let old_code = std::fs::read_to_string(&path)?;
    let auth = Auth::open(config(), database.clone())?;
    let code = std::fs::read_to_string(&path)?;
    assert_ne!(old_code, code);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(path.metadata()?.permissions().mode() & 0o777, 0o600);
    }

    let complete = |purpose, account: &str, code: &str, keys| {
        auth.complete(
            Challenge {
                request: Begin {
                    account: account.into(),
                    purpose,
                },
                message: "first setup".into(),
                expires: Instant::now() + CHALLENGE_TTL,
                login_cookie: String::new(),
            },
            Complete {
                id: String::new(),
                signature: None,
                invitation: Some(code.to_owned()),
                setup_code: Some(code.to_owned()),
                replacement: keys,
            },
        )
    };
    let keys = || replacement("first setup", &seed(), &std::array::from_fn(|_| seed()));
    assert!(auth.store.setup_required()?);
    assert!(complete(Purpose::Setup, "alice", old_code.trim(), Some(keys()))?.is_none());
    assert!(complete(Purpose::Setup, "alice", code.trim(), None)?.is_none());
    assert!(auth.store.setup_required()?);

    std::thread::scope(|scope| -> Result<()> {
        let first = scope.spawn(|| complete(Purpose::Setup, "alice", code.trim(), Some(keys())));
        let second = scope.spawn(|| complete(Purpose::Setup, "bob", code.trim(), Some(keys())));
        let alice = first.join().unwrap()?.is_some();
        let bob = second.join().unwrap()?.is_some();
        assert_ne!(alice, bob);
        let winner = if alice { "alice" } else { "bob" };
        assert!(!auth.store.setup_required()?);
        assert!(complete(Purpose::Enroll, "old-admin", &invitation, Some(keys()))?.is_none());
        assert!(auth.store.invitations(winner).is_ok());
        drop(Auth::open(config(), database.clone())?);
        assert!(!path.exists());
        auth.store.revoke(winner)?;
        assert!(complete(Purpose::Setup, "another", code.trim(), Some(keys()))?.is_none());
        Ok(())
    })?;
    let restarted = Auth::open(config(), database)?;
    assert!(restarted.store.setup_required()?);
    assert_ne!(std::fs::read_to_string(path)?, code);
    Ok(())
}

#[tokio::test]
async fn recovery_invalidates_the_whole_batch_and_revokes_sessions() -> Result<()> {
    let dir = private_dir()?;
    let ui = tempfile::tempdir()?;
    let database = Database::open(dir.path(), Some(ui.path()))?;
    let config = Config {
        origin: "https://ops.example.com".into(),
        invitation_approvals_required: 1,
    };
    let account = "operator@example.com";
    let invitation = bootstrap(database.clone(), account)?;
    let auth = Auth::open(config, database)?;
    let recovery_keys = || std::array::from_fn(|_| seed());
    let (old_primary, old_recovery, new_primary, new_recovery) =
        (seed(), recovery_keys(), seed(), recovery_keys());

    let complete = |purpose, message: &str, signature, replacement, invitation| {
        auth.complete(
            Challenge {
                request: Begin {
                    account: account.into(),
                    purpose,
                },
                message: message.into(),
                expires: Instant::now() + CHALLENGE_TTL,
                login_cookie: String::new(),
            },
            Complete {
                id: String::new(),
                signature,
                invitation,
                setup_code: None,
                replacement,
            },
        )
    };
    let old_session = complete(
        Purpose::Enroll,
        "enroll",
        None,
        Some(replacement("enroll", &old_primary, &old_recovery)),
        Some(invitation.clone()),
    )?
    .unwrap();
    assert_eq!(
        auth.account(&session_headers(&old_session))
            .await
            .as_deref(),
        Some(account)
    );
    assert!(
        complete(
            Purpose::Enroll,
            "retry",
            None,
            Some(replacement("retry", &new_primary, &new_recovery)),
            Some(invitation),
        )?
        .is_none()
    );

    let new_keys = replacement("recover", &new_primary, &new_recovery);
    let signature = sign(
        &old_recovery[1],
        &replacement_message("recover", &new_keys.keys),
    );
    let new_session = complete(
        Purpose::Recover,
        "recover",
        Some(signature),
        Some(new_keys),
        None,
    )?
    .unwrap();
    assert!(auth.account(&session_headers(&old_session)).await.is_none());
    assert_eq!(
        auth.account(&session_headers(&new_session))
            .await
            .as_deref(),
        Some(account)
    );
    assert!(
        complete(
            Purpose::SignIn,
            "sign in",
            Some(sign(&old_primary, "sign in")),
            None,
            None
        )?
        .is_none()
    );

    for old_code in &old_recovery {
        let next = replacement("again", &seed(), &recovery_keys());
        let wrong_signature = sign(old_code, &replacement_message("again", &next.keys));
        assert!(
            complete(
                Purpose::Recover,
                "again",
                Some(wrong_signature),
                Some(next),
                None
            )?
            .is_none()
        );
    }
    auth.store.revoke(account)?;
    assert!(auth.account(&session_headers(&new_session)).await.is_none());
    Ok(())
}

#[test]
fn invitation_threshold_counts_other_enrolled_managers_and_survives_restart() -> Result<()> {
    use super::store::InvitationError;

    let dir = private_dir()?;
    let store = Store(Database::open(dir.path(), None)?);
    let keys = || public_keys(&seed(), &std::array::from_fn(|_| seed()));
    store.bootstrap("alice")?;
    assert!(store.bootstrap("another").is_err());
    activate(&store, "alice", keys())?;
    assert!(store.bootstrap("another").is_err());

    let bob = store
        .request_invitation("bob".into(), "alice".into(), true, 3)
        .unwrap();
    assert_eq!(bob.invitation.approval.required, 0);
    store.issue(&bob.invitation.id, "alice").unwrap();
    activate(&store, "bob", keys())?;
    let carol = store
        .request_invitation("carol".into(), "alice".into(), false, 3)
        .unwrap();
    let id = &carol.invitation.id;
    assert_eq!(carol.invitation.approval.required, 1);
    assert!(matches!(
        store.issue(id, "alice"),
        Err(InvitationError::Conflict(_))
    ));
    assert!(matches!(
        store.approve(id, "alice".into()),
        Err(InvitationError::Conflict(_))
    ));
    assert!(matches!(
        store.approve(id, "carol".into()),
        Err(InvitationError::Forbidden)
    ));
    let approved = store.approve(id, "bob".into()).unwrap();
    assert_eq!(approved.invitation.approval.decisions.len(), 1);
    drop(store);

    let store = Store(Database::open(dir.path(), None)?);
    let retried = store.approve(id, "bob".into()).unwrap();
    assert_eq!(retried.invitation.approval.decisions.len(), 1);
    assert!(matches!(
        store.issue(id, "bob"),
        Err(InvitationError::Forbidden)
    ));
    let code = store.issue(id, "alice").unwrap();
    let replacement = store.issue(id, "alice").unwrap();
    let Account::Invited {
        hash,
        expires_at_ms,
    } = Store::read_account(&store.connection()?, "carol")?.unwrap()
    else {
        panic!("invitation should be issued");
    };
    assert!(!valid_invitation(&hash, expires_at_ms, &code));
    assert!(valid_invitation(&hash, expires_at_ms, &replacement));
    activate(&store, "carol", keys())?;
    assert!(matches!(
        store.invitations("carol"),
        Err(InvitationError::Forbidden)
    ));
    assert!(matches!(
        store.issue(id, "alice"),
        Err(InvitationError::Conflict(_))
    ));
    store.revoke("carol")?;
    let reinvite = store
        .request_invitation("carol".into(), "alice".into(), false, 3)
        .unwrap();
    assert_ne!(&reinvite.invitation.id, id);
    let rows = store.invitations("alice").unwrap();
    let historical = rows.iter().find(|row| &row.invitation.id == id).unwrap();
    assert_eq!(historical.invitation.approval.decisions.len(), 1);
    assert_eq!(serde_json::to_value(historical)?["state"], "revoked");
    assert!(matches!(
        store.issue(id, "alice"),
        Err(InvitationError::Conflict(_))
    ));

    let dana = store
        .request_invitation("dana".into(), "alice".into(), true, 3)
        .unwrap();
    store.approve(&dana.invitation.id, "bob".into()).unwrap();
    store.issue(&dana.invitation.id, "alice").unwrap();
    activate(&store, "dana", keys())?;
    let erin = store
        .request_invitation("erin".into(), "alice".into(), false, 3)
        .unwrap();
    let id = &erin.invitation.id;
    assert_eq!(erin.invitation.approval.required, 2);
    assert!(matches!(
        store.issue(id, "alice"),
        Err(InvitationError::Conflict(_))
    ));
    // Two SQLite connections can accept distinct votes without losing either.
    std::thread::scope(|scope| {
        for voter in ["bob", "dana"] {
            let store = &store;
            scope.spawn(move || store.approve(id, voter.into()).unwrap());
        }
    });
    let approved = store.approve(id, "bob".into()).unwrap();
    assert_eq!(approved.invitation.approval.decisions.len(), 2);
    assert!(store.issue(id, "alice").is_ok());
    Ok(())
}
