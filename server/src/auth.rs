//! Sign-in for the web UI. On when `sign_in.enabled` is true. Sessions live in memory,
//! so a restart signs everyone out.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{now, App};

const COOKIE: &str = "kmat_session";
const SESSION_SECS: i64 = 12 * 3600;

pub struct Login {
    username: String,
    password: String,
    /// Token to expiry time.
    sessions: Mutex<HashMap<String, i64>>,
    /// Lets one attempt through at a time, which limits password guessing.
    attempts: tokio::sync::Mutex<()>,
}

impl Login {
    pub fn new(username: String, password: String) -> Self {
        Login { username, password, sessions: Mutex::default(), attempts: Default::default() }
    }

    fn matches(&self, username: &str, password: &str) -> bool {
        // Both are always compared, so timing does not say which one was wrong.
        same(&self.username, username) & same(&self.password, password)
    }

    fn open(&self) -> anyhow::Result<String> {
        let mut bytes = [0u8; 32];
        getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("no random numbers: {e}"))?;
        let token = URL_SAFE_NO_PAD.encode(bytes);
        let mut sessions = self.sessions.lock().expect("sessions");
        sessions.retain(|_, until| *until > now());
        sessions.insert(token.clone(), now() + SESSION_SECS);
        Ok(token)
    }

    fn signed_in(&self, headers: &HeaderMap) -> bool {
        token(headers).is_some_and(|t| self.sessions.lock().expect("sessions").get(t).is_some_and(|until| *until > now()))
    }

    fn close(&self, headers: &HeaderMap) {
        if let Some(t) = token(headers) {
            self.sessions.lock().expect("sessions").remove(t);
        }
    }
}

/// Compares without stopping at the first difference.
fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |diff, (x, y)| diff | (x ^ y)) == 0
}

fn token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .find_map(|c| c.trim().strip_prefix(COOKIE)?.strip_prefix('='))
}

fn cookie(headers: &HeaderMap, value: &str, max_age: i64) -> String {
    // A TLS proxy in front says so, and then the cookie must never travel over plain HTTP.
    let secure = if headers.get("x-forwarded-proto").is_some_and(|v| v == "https") { "; Secure" } else { "" };
    format!("{COOKIE}={value}; Path=/; HttpOnly; SameSite=Strict; Max-Age={max_age}{secure}")
}

/// Who the browser is, so the UI knows whether to show the sign-in page.
pub async fn session(State(app): State<Arc<App>>, headers: HeaderMap) -> Json<Value> {
    Json(match &app.login {
        None => json!({ "loginEnabled": false, "signedIn": true, "username": null }),
        Some(l) => {
            let signed_in = l.signed_in(&headers);
            json!({ "loginEnabled": true, "signedIn": signed_in, "username": signed_in.then_some(&l.username) })
        }
    })
}

#[derive(Deserialize)]
pub struct Credentials {
    username: String,
    password: String,
}

pub async fn sign_in(State(app): State<Arc<App>>, headers: HeaderMap, Json(c): Json<Credentials>) -> Response {
    let Some(login) = &app.login else { return StatusCode::NO_CONTENT.into_response() };
    let _turn = login.attempts.lock().await;
    if !login.matches(&c.username, &c.password) {
        tokio::time::sleep(Duration::from_secs(1)).await;
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "Wrong username or password" }))).into_response();
    }
    match login.open() {
        Ok(t) => (StatusCode::NO_CONTENT, [(header::SET_COOKIE, cookie(&headers, &t, SESSION_SECS))]).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))).into_response(),
    }
}

pub async fn sign_out(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    if let Some(l) = &app.login {
        l.close(&headers);
    }
    (StatusCode::NO_CONTENT, [(header::SET_COOKIE, cookie(&headers, "", 0))]).into_response()
}

/// Guards the API.
pub async fn require(State(app): State<Arc<App>>, req: Request, next: Next) -> Response {
    if app.login.as_ref().is_some_and(|l| !l.signed_in(req.headers())) {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "Sign in to continue" }))).into_response();
    }
    next.run(req).await
}

/// Browsers send cookies along with some cross-site requests, so writes must come from this origin.
pub async fn same_origin(req: Request, next: Next) -> Response {
    if req.method() != Method::GET {
        if let Some(site) = req.headers().get("sec-fetch-site").and_then(|v| v.to_str().ok()) {
            if site != "same-origin" && site != "none" {
                return (StatusCode::FORBIDDEN, "cross-site request refused").into_response();
            }
        }
    }
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_cookie(value: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(header::COOKIE, value.parse().unwrap());
        h
    }

    #[test]
    fn only_the_right_pair_matches() {
        let l = Login::new("admin".into(), "pa:ss".into());
        assert!(l.matches("admin", "pa:ss"));
        for (u, p) in [("admin", "pa:s"), ("admin", ""), ("Admin", "pa:ss"), ("", "")] {
            assert!(!l.matches(u, p));
        }
    }

    #[test]
    fn a_session_lasts_until_sign_out() {
        let l = Login::new("a".into(), "b".into());
        let t = l.open().unwrap();
        let h = with_cookie(&format!("other=1; {COOKIE}={t}"));
        assert!(l.signed_in(&h));
        assert!(!l.signed_in(&with_cookie(&format!("{COOKIE}=made-up"))));
        l.close(&h);
        assert!(!l.signed_in(&h));
    }
}
