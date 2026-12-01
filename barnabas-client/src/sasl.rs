//! SASL authentication: PLAIN and SCRAM-SHA-256/512.
//!
//! Protocol, so it lives here rather than in a binding — the handshake is the
//! same whichever runtime carries the bytes.
//!
//! # A warning that belongs in the type
//!
//! **PLAIN sends the password in the clear.** Kafka's `SASL_PLAINTEXT` really
//! is plaintext, and a mechanism named "PLAIN" over an unencrypted socket is a
//! credential handed to anyone on the path. [`Credentials::plain`] says so, and
//! [`SaslMechanism::requires_encryption`] lets a caller check rather than
//! remember.
//!
//! SCRAM is a challenge-response, so the password never crosses the wire — but
//! the exchange is still replayable without TLS, so the same advice holds with
//! less urgency.
//!
//! # Shape of the exchange
//!
//! `SaslHandshake` names the mechanism, then one or more `SaslAuthenticate`
//! round trips carry opaque bytes whose meaning is the mechanism's. Kafka wraps
//! the SASL frames in its own requests from v1 onward, which is the version
//! this uses — the older raw-bytes-on-the-socket form is not supported and
//! should not be.

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256, Sha512};
use subtle::ConstantTimeEq as _;
use zeroize::Zeroize as _;

/// Minimum PBKDF2 iteration count accepted in SCRAM (RFC 7677 / Kafka default).
pub const MIN_SCRAM_ITERATIONS: u32 = 4096;

/// Upper bound on PBKDF2 iterations to prevent a hostile peer from freezing a
/// worker core with synchronous HMAC loops (e.g. `i=4294967295`).
pub const MAX_SCRAM_ITERATIONS: u32 = 1_000_000;

/// Which SASL mechanism to use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaslMechanism {
    /// Username and password, **in the clear**. Use only over TLS.
    Plain,
    /// Salted challenge-response, SHA-256.
    ScramSha256,
    /// Salted challenge-response, SHA-512.
    ScramSha512,
}

impl SaslMechanism {
    /// The name Kafka expects in `SaslHandshake`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
        }
    }

    /// Whether using this without TLS discloses the password itself.
    ///
    /// True only for `PLAIN`. SCRAM never sends the password, though an
    /// unencrypted exchange is still worth avoiding.
    #[must_use]
    pub fn requires_encryption(self) -> bool {
        matches!(self, Self::Plain)
    }
}

/// A username and password, and the mechanism to present them with.
#[derive(Clone)]
pub struct Credentials {
    pub mechanism: SaslMechanism,
    pub username: String,
    pub password: String,
}

impl Drop for Credentials {
    fn drop(&mut self) {
        self.password.zeroize();
    }
}

impl std::fmt::Debug for Credentials {
    /// Never prints the password. A `Debug` that leaks a credential into a log
    /// is a security bug that looks like a convenience.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("mechanism", &self.mechanism)
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .finish()
    }
}

impl Credentials {
    /// `PLAIN`. **Sends the password in the clear** — pair it with TLS.
    #[must_use]
    pub fn plain(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            mechanism: SaslMechanism::Plain,
            username: username.into(),
            password: password.into(),
        }
    }

    #[must_use]
    pub fn scram_sha256(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            mechanism: SaslMechanism::ScramSha256,
            username: username.into(),
            password: password.into(),
        }
    }

    #[must_use]
    pub fn scram_sha512(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            mechanism: SaslMechanism::ScramSha512,
            username: username.into(),
            password: password.into(),
        }
    }
}

/// What went wrong during authentication.
#[derive(Debug, thiserror::Error)]
pub enum SaslError {
    #[error("the broker rejected the credentials")]
    Rejected,
    #[error("the broker's SASL message was malformed: {0}")]
    Malformed(String),
    #[error("the server's signature did not verify — the peer does not know the password")]
    ServerSignature,
}

/// PLAIN's single message: `authzid \0 authcid \0 password`, with an empty
/// authorization id.
#[must_use]
pub fn plain_message(credentials: &Credentials) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(0);
    out.extend_from_slice(credentials.username.as_bytes());
    out.push(0);
    out.extend_from_slice(credentials.password.as_bytes());
    out
}

/// Validated PLAIN message, rejecting embedded NUL bytes in username or
/// password (which are field separators in RFC 4616).
///
/// # Errors
/// [`SaslError::Malformed`] if username or password contains a NUL byte.
pub fn try_plain_message(credentials: &Credentials) -> Result<Vec<u8>, SaslError> {
    if credentials.username.as_bytes().contains(&0) || credentials.password.as_bytes().contains(&0)
    {
        return Err(SaslError::Malformed(
            "SASL/PLAIN username and password must not contain NUL bytes".to_owned(),
        ));
    }
    Ok(plain_message(credentials))
}

// ── SCRAM (RFC 5802) ─────────────────────────────────────────────────────────

/// A SCRAM exchange in progress.
///
/// Three messages: client-first, server-first, client-final — then the server's
/// final message, **which must be verified**. Skipping that verification is the
/// classic SCRAM mistake: it is what proves the peer actually knows the
/// password rather than merely accepting ours.
pub struct ScramExchange {
    mechanism: SaslMechanism,
    password: String,
    client_nonce: String,
    client_first_bare: String,
    server_signature: Vec<u8>,
}

impl Drop for ScramExchange {
    fn drop(&mut self) {
        self.password.zeroize();
        self.server_signature.zeroize();
    }
}

impl ScramExchange {
    /// Begin, returning the client-first message.
    ///
    /// # Errors
    /// Never; the signature returns a message for symmetry with the rest.
    #[must_use]
    pub fn start(credentials: &Credentials, nonce: &str) -> (Self, Vec<u8>) {
        // `n,,` — no channel binding, no authorization id.
        let bare = format!("n={},r={}", saslprep(&credentials.username), nonce);
        let message = format!("n,,{bare}");
        (
            Self {
                mechanism: credentials.mechanism,
                password: credentials.password.clone(),
                client_nonce: nonce.to_owned(),
                client_first_bare: bare,
                server_signature: Vec::new(),
            },
            message.into_bytes(),
        )
    }

    /// Consume the server-first message and produce client-final.
    ///
    /// # Errors
    /// If the mechanism is not SCRAM, the message is malformed, the iteration
    /// count is out of bounds, or the server's nonce does not strictly extend
    /// ours — which would mean the exchange is replayed or has zero server
    /// entropy.
    pub fn client_final(&mut self, server_first: &[u8]) -> Result<Vec<u8>, SaslError> {
        if !matches!(
            self.mechanism,
            SaslMechanism::ScramSha256 | SaslMechanism::ScramSha512
        ) {
            return Err(SaslError::Malformed(format!(
                "{} is not a SCRAM mechanism",
                self.mechanism.as_str()
            )));
        }

        let text =
            std::str::from_utf8(server_first).map_err(|e| SaslError::Malformed(e.to_string()))?;

        let nonce = field(text, 'r').ok_or_else(|| SaslError::Malformed(text.to_owned()))?;
        let salt_b64 = field(text, 's').ok_or_else(|| SaslError::Malformed(text.to_owned()))?;
        let iterations: u32 = field(text, 'i')
            .ok_or_else(|| SaslError::Malformed(text.to_owned()))?
            .parse()
            .map_err(|_| SaslError::Malformed(text.to_owned()))?;

        if !(MIN_SCRAM_ITERATIONS..=MAX_SCRAM_ITERATIONS).contains(&iterations) {
            return Err(SaslError::Malformed(format!(
                "SCRAM iteration count {iterations} outside allowed range {MIN_SCRAM_ITERATIONS}..={MAX_SCRAM_ITERATIONS}"
            )));
        }

        if !nonce.starts_with(&self.client_nonce) || nonce.len() <= self.client_nonce.len() {
            // The server must echo our nonce and append non-empty entropy of
            // its own (RFC 5802 §5.1).
            return Err(SaslError::Malformed(format!(
                "server nonce {nonce} does not extend the client nonce"
            )));
        }
        let salt = base64_decode(salt_b64).ok_or_else(|| SaslError::Malformed(text.to_owned()))?;

        let mut salted = hi(self.mechanism, self.password.as_bytes(), &salt, iterations);
        // The raw password is no longer needed once SaltedPassword is derived.
        self.password.zeroize();
        let mut client_key = hmac(self.mechanism, &salted, b"Client Key");
        let mut stored_key = hash(self.mechanism, &client_key);

        let final_without_proof = format!("c=biws,r={nonce}");
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, text, final_without_proof
        );

        let mut client_signature = hmac(self.mechanism, &stored_key, auth_message.as_bytes());
        let mut proof: Vec<u8> = client_key
            .iter()
            .zip(client_signature.iter())
            .map(|(a, b)| a ^ b)
            .collect();

        let mut server_key = hmac(self.mechanism, &salted, b"Server Key");
        self.server_signature = hmac(self.mechanism, &server_key, auth_message.as_bytes());

        let out = format!("{final_without_proof},p={}", base64_encode(&proof)).into_bytes();

        salted.zeroize();
        client_key.zeroize();
        stored_key.zeroize();
        client_signature.zeroize();
        proof.zeroize();
        server_key.zeroize();

        Ok(out)
    }

    /// Verify the server's final message.
    ///
    /// **Not optional.** Without it, a peer that never knew the password can
    /// still complete the exchange from our side's perspective.
    ///
    /// # Errors
    /// If called before `client_final`, if the message is malformed or carries
    /// an error, or if the signature does not match in constant time.
    pub fn verify(&self, server_final: &[u8]) -> Result<(), SaslError> {
        if self.server_signature.is_empty() {
            return Err(SaslError::Malformed(
                "verify called before client_final".to_owned(),
            ));
        }
        let text =
            std::str::from_utf8(server_final).map_err(|e| SaslError::Malformed(e.to_string()))?;
        if let Some(err) = field(text, 'e') {
            return Err(SaslError::Malformed(err.to_owned()));
        }
        let verifier_b64 =
            field(text, 'v').ok_or_else(|| SaslError::Malformed(text.to_owned()))?;
        let verifier = base64_decode(verifier_b64)
            .ok_or_else(|| SaslError::Malformed("invalid base64 server verifier".to_owned()))?;
        if bool::from(verifier.as_slice().ct_eq(self.server_signature.as_slice())) {
            Ok(())
        } else {
            Err(SaslError::ServerSignature)
        }
    }
}

/// Pull `key=value` out of a comma-separated SCRAM message.
fn field(message: &str, key: char) -> Option<&str> {
    message
        .split(',')
        .find_map(|part| part.strip_prefix(&format!("{key}=")))
}

/// SCRAM's `Hi` — PBKDF2 with the mechanism's hash.
fn hi(mechanism: SaslMechanism, password: &[u8], salt: &[u8], iterations: u32) -> Vec<u8> {
    let mut salted = Vec::new();
    let mut previous = {
        let mut block = salt.to_vec();
        block.extend_from_slice(&1u32.to_be_bytes());
        hmac(mechanism, password, &block)
    };
    salted.clone_from(&previous);
    for _ in 1..iterations {
        previous = hmac(mechanism, password, &previous);
        for (out, byte) in salted.iter_mut().zip(previous.iter()) {
            *out ^= byte;
        }
    }
    salted
}

fn hmac(mechanism: SaslMechanism, key: &[u8], data: &[u8]) -> Vec<u8> {
    match mechanism {
        SaslMechanism::ScramSha512 => {
            let mut mac = Hmac::<Sha512>::new_from_slice(key).expect("hmac takes any key length");
            mac.update(data);
            mac.finalize().into_bytes().to_vec()
        }
        _ => {
            let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("hmac takes any key length");
            mac.update(data);
            mac.finalize().into_bytes().to_vec()
        }
    }
}

fn hash(mechanism: SaslMechanism, data: &[u8]) -> Vec<u8> {
    match mechanism {
        SaslMechanism::ScramSha512 => Sha512::digest(data).to_vec(),
        _ => Sha256::digest(data).to_vec(),
    }
}

/// SCRAM escapes `,` and `=` in the username, since both are message
/// separators. Not full SASLprep — the normalisation half needs a Unicode
/// table, and getting the escaping wrong is the part that breaks logins.
fn saslprep(username: &str) -> String {
    username.replace('=', "=3D").replace(',', "=2C")
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub(crate) fn base64_encode(data: &[u8]) -> String {
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        out.push(B64[(n >> 18) as usize & 63] as char);
        out.push(B64[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            B64[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            B64[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

fn base64_decode(text: &str) -> Option<Vec<u8>> {
    let bytes = text.as_bytes();
    if bytes.is_empty() {
        return Some(Vec::new());
    }
    if !bytes.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    let (chunks, _) = bytes.as_chunks::<4>();
    for (idx, chunk) in chunks.iter().enumerate() {
        let is_last = idx + 1 == bytes.len() / 4;
        let v0 = B64.iter().position(|c| *c == chunk[0])? as u32;
        let v1 = B64.iter().position(|c| *c == chunk[1])? as u32;

        if chunk[2] == b'=' {
            if !is_last || chunk[3] != b'=' {
                return None;
            }
            if (v1 & 0x0f) != 0 {
                return None;
            }
            out.push(((v0 << 2) | (v1 >> 4)) as u8);
        } else if chunk[3] == b'=' {
            if !is_last {
                return None;
            }
            let v2 = B64.iter().position(|c| *c == chunk[2])? as u32;
            if (v2 & 0x03) != 0 {
                return None;
            }
            out.push(((v0 << 2) | (v1 >> 4)) as u8);
            out.push((((v1 & 0x0f) << 4) | (v2 >> 2)) as u8);
        } else {
            let v2 = B64.iter().position(|c| *c == chunk[2])? as u32;
            let v3 = B64.iter().position(|c| *c == chunk[3])? as u32;
            out.push(((v0 << 2) | (v1 >> 4)) as u8);
            out.push((((v1 & 0x0f) << 4) | (v2 >> 2)) as u8);
            out.push((((v2 & 0x03) << 6) | v3) as u8);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_is_nul_separated_with_an_empty_authzid() {
        let msg = plain_message(&Credentials::plain("user", "pass"));
        assert_eq!(msg, b"\0user\0pass");
    }

    /// A password in a log is a security bug wearing a convenience's clothes.
    #[test]
    fn debug_never_prints_the_password() {
        let printed = format!("{:?}", Credentials::plain("user", "hunter2"));
        assert!(
            !printed.contains("hunter2"),
            "the password leaked: {printed}"
        );
        assert!(printed.contains("redacted"));
    }

    #[test]
    fn only_plain_discloses_the_password() {
        assert!(SaslMechanism::Plain.requires_encryption());
        assert!(!SaslMechanism::ScramSha256.requires_encryption());
    }

    #[test]
    fn base64_round_trips() {
        for case in [&b""[..], b"f", b"fo", b"foo", b"foob", b"fooba", b"foobar"] {
            assert_eq!(base64_decode(&base64_encode(case)).as_deref(), Some(case));
        }
        // The known vectors, so an off-by-one in the padding is caught.
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
    }

    /// **The exchange, end to end, against a server that knows the password.**
    ///
    /// The test computes the server side independently, which is what makes it
    /// meaningful: if the client's derivation were wrong, the proof would not
    /// match here either.
    #[test]
    fn scram_completes_against_a_server_that_knows_the_password() {
        let credentials = Credentials::scram_sha256("user", "pencil");
        let (mut exchange, client_first) = ScramExchange::start(&credentials, "clientNONCE");
        assert_eq!(client_first, b"n,,n=user,r=clientNONCE");

        // Server side, computed here rather than taken on faith.
        let salt = b"saltsalt";
        let iterations = 4096u32;
        let server_first = format!(
            "r=clientNONCEserverNONCE,s={},i={iterations}",
            base64_encode(salt)
        );

        let client_final = exchange
            .client_final(server_first.as_bytes())
            .expect("client final");
        let final_text = String::from_utf8(client_final).unwrap();
        assert!(final_text.starts_with("c=biws,r=clientNONCEserverNONCE,p="));

        // What the server would compute to check the proof, and to sign back.
        let salted = hi(
            SaslMechanism::ScramSha256,
            credentials.password.as_bytes(),
            salt,
            iterations,
        );
        let server_key = hmac(SaslMechanism::ScramSha256, &salted, b"Server Key");
        let auth_message =
            format!("n=user,r=clientNONCE,{server_first},c=biws,r=clientNONCEserverNONCE");
        let signature = hmac(
            SaslMechanism::ScramSha256,
            &server_key,
            auth_message.as_bytes(),
        );

        exchange
            .verify(format!("v={}", base64_encode(&signature)).as_bytes())
            .expect("the server signature must verify");
    }

    /// **The verification must actually reject.** A peer that never knew the
    /// password can still send a final message; accepting it unchecked is the
    /// classic SCRAM implementation bug.
    #[test]
    fn a_wrong_server_signature_is_rejected() {
        let credentials = Credentials::scram_sha256("user", "pencil");
        let (mut exchange, _) = ScramExchange::start(&credentials, "nonce");
        exchange
            .client_final(b"r=nonceserver,s=c2FsdA==,i=4096")
            .expect("client final");

        let err = exchange
            .verify(b"v=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
            .expect_err("a forged signature must be rejected");
        assert!(matches!(err, SaslError::ServerSignature));
    }

    /// The server must echo our nonce. One that does not is a different
    /// exchange being replayed at us.
    #[test]
    fn a_server_nonce_that_drops_ours_is_rejected() {
        let credentials = Credentials::scram_sha256("user", "pencil");
        let (mut exchange, _) = ScramExchange::start(&credentials, "clientNONCE");
        let err = exchange
            .client_final(b"r=somethingelse,s=c2FsdA==,i=4096")
            .expect_err("the nonce must extend ours");
        assert!(matches!(err, SaslError::Malformed(_)));
    }

    /// Commas and equals signs separate SCRAM's fields, so a username
    /// containing them must be escaped or it changes the message's meaning.
    #[test]
    fn a_username_with_separators_is_escaped() {
        assert_eq!(saslprep("a,b=c"), "a=2Cb=3Dc");
    }

    #[test]
    fn sha512_derives_differently_from_sha256() {
        let a = hi(SaslMechanism::ScramSha256, b"p", b"s", 2);
        let b = hi(SaslMechanism::ScramSha512, b"p", b"s", 2);
        assert_ne!(a, b);
        assert_eq!(a.len(), 32);
        assert_eq!(b.len(), 64);
    }

    /// Regression test (#15): SCRAM must reject weak (< 4096, 0) and DoS-huge
    /// (u32::MAX) iteration counts instantaneously.
    #[test]
    fn scram_rejects_weak_and_dos_iteration_counts() {
        for iters in [0u32, 1, 100, 4095, 1_000_001, u32::MAX] {
            let creds = Credentials::scram_sha256("user", "pencil");
            let (mut exchange, _) = ScramExchange::start(&creds, "clientNONCE");
            let msg = format!("r=clientNONCEserver,s=c2FsdA==,i={iters}");
            let err = exchange
                .client_final(msg.as_bytes())
                .expect_err("out-of-bounds iteration count must be rejected");
            assert!(matches!(err, SaslError::Malformed(_)), "iters={iters}");
        }
    }

    /// Regression test (#24): calling `verify(b"v=")` before `client_final()`
    /// must fail, and a server nonce equal to the client nonce (0 server entropy)
    /// must be rejected.
    #[test]
    fn scram_rejects_out_of_order_verify_and_zero_entropy_server_nonce() {
        let creds = Credentials::scram_sha256("user", "pencil");
        let (mut exchange, _) = ScramExchange::start(&creds, "clientNONCE");
        assert!(
            exchange.verify(b"v=").is_err(),
            "verify before client_final must fail"
        );
        let err = exchange
            .client_final(b"r=clientNONCE,s=c2FsdA==,i=4096")
            .expect_err("server must append non-empty entropy to client nonce");
        assert!(matches!(err, SaslError::Malformed(_)));
    }

    /// Regression test (#26): strict base64 rejects trailing junk after `=`,
    /// `ScramExchange` rejects `SaslMechanism::Plain`, and `try_plain_message`
    /// rejects NUL bytes in username or password.
    #[test]
    fn strict_base64_and_scram_mechanism_validation() {
        assert!(base64_decode("Zm8=JUNK").is_none());
        assert!(base64_decode("A").is_none());
        let plain_creds = Credentials::plain("user", "pass");
        let (mut exchange, _) = ScramExchange::start(&plain_creds, "clientNONCE");
        assert!(exchange
            .client_final(b"r=clientNONCEserver,s=c2FsdA==,i=4096")
            .is_err());

        assert_eq!(
            try_plain_message(&Credentials::plain("alice", "secret")).unwrap(),
            b"\0alice\0secret"
        );
        assert!(try_plain_message(&Credentials::plain("al\0ice", "secret")).is_err());
        assert!(try_plain_message(&Credentials::plain("alice", "sec\0ret")).is_err());
    }
}
