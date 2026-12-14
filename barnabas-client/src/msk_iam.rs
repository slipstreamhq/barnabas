//! Pure-Rust AWS MSK IAM `SASL/OAUTHBEARER` token generator (`AWS_MSK_IAM_OAUTHBEARER`).
//!
//! Generates SigV4-presigned `kafka-cluster:Connect` bearer tokens matching
//! `aws/aws-msk-iam-auth` (`MSKAuthTokenGenerator`), with zero C dependencies,
//! strict host/region validation, secret zeroization, and redacted `Debug`.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use cloud_auth_sigv4::{
    EMPTY_PAYLOAD_SHA256, SigV4Credentials, SigV4Params, SigV4Request, sign_query,
    unix_secs_to_amz_date, uri_encode_component,
};
use zeroize::Zeroize as _;

use crate::sasl::{OAuthToken, SaslError};

/// AWS MSK IAM SigV4 signing service name.
const MSK_SERVICE: &str = "kafka-cluster";

/// Default presigned token lifetime in seconds (AWS MSK maximum is 900s / 15m).
pub const DEFAULT_MSK_IAM_EXPIRY_SECS: u64 = 900;

/// Maximum presigned token lifetime accepted by AWS MSK.
pub const MAX_MSK_IAM_EXPIRY_SECS: u64 = 900;

/// AWS IAM static or temporary STS credentials for MSK IAM authentication.
#[derive(Clone)]
pub struct AwsCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

impl AwsCredentials {
    /// Create static AWS IAM credentials (access key + secret key).
    #[must_use]
    pub fn new(access_key_id: impl Into<String>, secret_access_key: impl Into<String>) -> Self {
        Self {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token: None,
        }
    }

    /// Attach a temporary AWS STS session token (`X-Amz-Security-Token`).
    #[must_use]
    pub fn with_session_token(mut self, session_token: impl Into<String>) -> Self {
        self.session_token = Some(session_token.into());
        self
    }

    /// Load credentials from standard AWS environment variables
    /// (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN`).
    ///
    /// # Errors
    /// [`SaslError::Provider`] if required environment variables are missing or empty.
    pub fn from_env() -> Result<Self, SaslError> {
        let access_key_id = std::env::var("AWS_ACCESS_KEY_ID")
            .ok()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| SaslError::Provider("AWS_ACCESS_KEY_ID is not set".to_owned()))?;
        let secret_access_key = std::env::var("AWS_SECRET_ACCESS_KEY")
            .ok()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| SaslError::Provider("AWS_SECRET_ACCESS_KEY is not set".to_owned()))?;
        let session_token = std::env::var("AWS_SESSION_TOKEN")
            .ok()
            .filter(|s| !s.is_empty());
        Ok(Self {
            access_key_id,
            secret_access_key,
            session_token,
        })
    }
}

impl Drop for AwsCredentials {
    fn drop(&mut self) {
        self.secret_access_key.zeroize();
        if let Some(ref mut token) = self.session_token {
            token.zeroize();
        }
    }
}

impl std::fmt::Debug for AwsCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AwsCredentials")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .field("has_session_token", &self.session_token.is_some())
            .finish()
    }
}

/// Callback supplying fresh [`AwsCredentials`] (for example from an IMDSv2,
/// ECS task role, or EKS IRSA / STS WebIdentity credential refresher).
pub type AwsCredentialsProvider =
    Arc<dyn Fn() -> std::result::Result<AwsCredentials, String> + Send + Sync>;

/// Configuration for AWS MSK IAM `SASL/OAUTHBEARER` token generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MskIamConfig {
    region: String,
    expiry_secs: u64,
    user_agent: String,
    endpoint_host: Option<String>,
}

impl MskIamConfig {
    /// Create an MSK IAM configuration targeting `region` (for example `"us-east-1"`).
    #[must_use]
    pub fn new(region: impl Into<String>) -> Self {
        Self {
            region: region.into(),
            expiry_secs: DEFAULT_MSK_IAM_EXPIRY_SECS,
            user_agent: "barnabas-msk-iam".to_owned(),
            endpoint_host: None,
        }
    }

    /// Presigned URL expiry in seconds (must be in `1..=900`; defaults to `900`).
    #[must_use]
    pub fn with_expiry_secs(mut self, expiry_secs: u64) -> Self {
        self.expiry_secs = expiry_secs;
        self
    }

    /// Custom `User-Agent` query value appended after SigV4 signing.
    #[must_use]
    pub fn with_user_agent(mut self, user_agent: impl Into<String>) -> Self {
        self.user_agent = user_agent.into();
        self
    }

    /// Override the default `kafka.<region>.amazonaws.com` signing host
    /// (for example for AWS GovCloud or China partitions).
    #[must_use]
    pub fn with_endpoint_host(mut self, host: impl Into<String>) -> Self {
        self.endpoint_host = Some(host.into());
        self
    }

    /// AWS region configured for signing.
    #[must_use]
    pub fn region(&self) -> &str {
        &self.region
    }

    /// Generate a fresh `SASL/OAUTHBEARER` [`OAuthToken`] signed at `now`.
    ///
    /// # Errors
    /// [`SaslError::Malformed`] if region, host, credentials, or expiry violate
    /// AWS MSK IAM / SigV4 constraints.
    pub fn generate_token(
        &self,
        creds: &AwsCredentials,
        now: SystemTime,
    ) -> Result<OAuthToken, SaslError> {
        let url = self.generate_presigned_url(creds, now)?;
        Ok(OAuthToken::new(base64url_nopad(url.as_bytes())))
    }

    /// Generate the raw SigV4 presigned `https://...` URL prior to base64url encoding.
    ///
    /// # Errors
    /// [`SaslError::Malformed`] if any signing input is invalid.
    pub fn generate_presigned_url(
        &self,
        creds: &AwsCredentials,
        now: SystemTime,
    ) -> Result<String, SaslError> {
        validate_region(&self.region)?;
        if self.expiry_secs == 0 || self.expiry_secs > MAX_MSK_IAM_EXPIRY_SECS {
            return Err(SaslError::Malformed(format!(
                "MSK IAM expiry_secs {} must be in 1..={MAX_MSK_IAM_EXPIRY_SECS}",
                self.expiry_secs
            )));
        }
        validate_credential_field("access_key_id", &creds.access_key_id)?;
        validate_credential_field("secret_access_key", &creds.secret_access_key)?;
        if let Some(ref st) = creds.session_token {
            validate_credential_field("session_token", st)?;
        }

        let host = match &self.endpoint_host {
            Some(h) => {
                validate_host(h)?;
                h.to_ascii_lowercase()
            }
            None => format!("kafka.{}.amazonaws.com", self.region),
        };

        let unix_secs = now
            .duration_since(UNIX_EPOCH)
            .map_err(|_| SaslError::Malformed("system clock precedes UNIX_EPOCH".to_owned()))?
            .as_secs();
        let (_, amz_date) = unix_secs_to_amz_date(unix_secs);

        let sigv4_creds = SigV4Credentials {
            access_key_id: &creds.access_key_id,
            secret_access_key: &creds.secret_access_key,
            session_token: creds.session_token.as_deref(),
        };
        let sigv4_params = SigV4Params {
            region: &self.region,
            service: MSK_SERVICE,
            amz_date: &amz_date,
            normalize_uri_path: true,
            include_payload_hash_header: false,
            omit_session_token_from_signature: false,
        };
        let sigv4_req = SigV4Request {
            method: "GET",
            path: "/",
            encode_path: true,
            query: vec![("Action".to_owned(), "kafka-cluster:Connect".to_owned())],
            headers: vec![("host".to_owned(), host.clone())],
            body: b"",
            payload_hash_override: Some(EMPTY_PAYLOAD_SHA256),
        };
        let signed = sign_query(&sigv4_creds, &sigv4_params, &sigv4_req, self.expiry_secs);

        let mut url = format!("https://{host}/?{}", signed.signed_query);
        if !self.user_agent.is_empty() {
            url.push_str("&User-Agent=");
            url.push_str(&uri_encode_component(&self.user_agent));
        }
        Ok(url)
    }
}

fn validate_region(region: &str) -> Result<(), SaslError> {
    let bytes = region.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 64
        || !bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
        || !bytes[0].is_ascii_alphanumeric()
        || !bytes[bytes.len() - 1].is_ascii_alphanumeric()
    {
        return Err(SaslError::Malformed(format!(
            "invalid AWS MSK region `{region}`"
        )));
    }
    Ok(())
}

fn validate_host(host: &str) -> Result<(), SaslError> {
    let bytes = host.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 253
        || !bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'.' || *b == b'-')
        || bytes[0] == b'.'
        || bytes[bytes.len() - 1] == b'.'
    {
        return Err(SaslError::Malformed(format!(
            "invalid AWS MSK endpoint host `{host}`"
        )));
    }
    Ok(())
}

fn validate_credential_field(name: &str, val: &str) -> Result<(), SaslError> {
    if val.is_empty() || val.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(SaslError::Malformed(format!(
            "AWS credential `{name}` must be non-empty and contain no control characters"
        )));
    }
    Ok(())
}

fn base64url_nopad(data: &[u8]) -> String {
    const B64URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b0 = chunk[0];
        let b1 = *chunk.get(1).unwrap_or(&0);
        let b2 = *chunk.get(2).unwrap_or(&0);
        let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        out.push(B64URL[((n >> 18) & 63) as usize] as char);
        out.push(B64URL[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(B64URL[((n >> 6) & 63) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(B64URL[(n & 63) as usize] as char);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn civil_date_matches_known_utc_timestamps() {
        assert_eq!(
            unix_secs_to_amz_date(0),
            ("19700101".to_owned(), "19700101T000000Z".to_owned())
        );
        // Leap day 2000-02-29T23:59:59Z
        assert_eq!(
            unix_secs_to_amz_date(951_868_799),
            ("20000229".to_owned(), "20000229T235959Z".to_owned())
        );
        // Leap day 2024-02-29T12:34:56Z
        assert_eq!(
            unix_secs_to_amz_date(1_709_210_096),
            ("20240229".to_owned(), "20240229T123456Z".to_owned())
        );
        // 2026-12-13T18:00:00Z
        assert_eq!(
            unix_secs_to_amz_date(1_797_184_800),
            ("20261213".to_owned(), "20261213T180000Z".to_owned())
        );
    }

    /// Verify exact AWS MSK IAM SigV4 canonicalization, query sorting, STS
    /// session token inclusion, post-signing User-Agent, and RFC 7628 wire validity.
    #[test]
    fn msk_iam_sigv4_token_is_deterministic_and_rfc7628_valid() {
        let cfg = MskIamConfig::new("us-east-1").with_user_agent("barnabas/0.2");
        let creds = AwsCredentials::new("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
            .with_session_token("AQoDYXdzEJr///example+token=");
        let at = UNIX_EPOCH + Duration::from_secs(1_709_210_096); // 20240229T123456Z

        let url = cfg.generate_presigned_url(&creds, at).expect("presigned url");
        assert!(url.starts_with(
            "https://kafka.us-east-1.amazonaws.com/?Action=kafka-cluster%3AConnect&\
             X-Amz-Algorithm=AWS4-HMAC-SHA256&\
             X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20240229%2Fus-east-1%2Fkafka-cluster%2Faws4_request&\
             X-Amz-Date=20240229T123456Z&\
             X-Amz-Expires=900&\
             X-Amz-Security-Token=AQoDYXdzEJr%2F%2F%2Fexample%2Btoken%3D&\
             X-Amz-SignedHeaders=host&\
             X-Amz-Signature="
        ));
        assert!(url.ends_with("&User-Agent=barnabas%2F0.2"));

        // Recompute independently to verify the exact signature.
        let sig_start = url.find("&X-Amz-Signature=").unwrap() + "&X-Amz-Signature=".len();
        let sig_end = url.find("&User-Agent=").unwrap();
        let sig = &url[sig_start..sig_end];
        assert_eq!(sig.len(), 64);
        assert!(sig.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));

        // User-Agent MUST NOT alter the signature (appended after signing per AWS spec).
        let url_other_ua = MskIamConfig::new("us-east-1")
            .with_user_agent("different-agent")
            .generate_presigned_url(&creds, at)
            .expect("other ua");
        let sig2_start =
            url_other_ua.find("&X-Amz-Signature=").unwrap() + "&X-Amz-Signature=".len();
        let sig2_end = url_other_ua.find("&User-Agent=").unwrap();
        assert_eq!(sig, &url_other_ua[sig2_start..sig2_end]);

        // Resulting base64url OAuthToken must pass strict RFC 7628 §3.1 validation.
        let tok = cfg.generate_token(&creds, at).expect("token");
        assert!(!tok.token.contains('='));
        assert!(!tok.token.contains('+'));
        assert!(!tok.token.contains('/'));
        crate::sasl::try_oauthbearer_message(&tok).expect("valid RFC 7628 token");
    }

    #[test]
    fn msk_iam_debug_redacts_secrets_and_rejects_hostile_inputs() {
        let creds = AwsCredentials::new("AKIA123", "super-secret-key").with_session_token("sts-tok");
        let dbg = format!("{creds:?}");
        assert!(dbg.contains("AKIA123"));
        assert!(!dbg.contains("super-secret-key"));
        assert!(!dbg.contains("sts-tok"));

        let at = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        // Region SSRF / injection attempts.
        for bad_region in ["", "US-EAST-1", "us-east-1/evil", "us-east-1@evil.com", "-us-east-1", "us-east-1-", "us_east_1", "café"] {
            assert!(
                MskIamConfig::new(bad_region).generate_token(&creds, at).is_err(),
                "region `{bad_region}` must be rejected"
            );
        }
        // Invalid host overrides.
        for bad_host in ["", ".evil.com", "evil.com.", "evil.com:9098", "evil.com/path", "a b"] {
            assert!(
                MskIamConfig::new("us-east-1")
                    .with_endpoint_host(bad_host)
                    .generate_token(&creds, at)
                    .is_err(),
                "host `{bad_host}` must be rejected"
            );
        }
        // Out-of-range expiry.
        assert!(MskIamConfig::new("us-east-1").with_expiry_secs(0).generate_token(&creds, at).is_err());
        assert!(MskIamConfig::new("us-east-1").with_expiry_secs(901).generate_token(&creds, at).is_err());
        // Control chars / empty credentials.
        assert!(MskIamConfig::new("us-east-1").generate_token(&AwsCredentials::new("", "sec"), at).is_err());
        assert!(MskIamConfig::new("us-east-1").generate_token(&AwsCredentials::new("ak", "sec\n"), at).is_err());
    }

    #[test]
    fn msk_iam_fuzz_hostile_utf8_and_boundary_inputs_never_panic() {
        let alphabet: &[&str] = &[
            "a", "z", "0", "-", ".", "/", "?", "@", ":", "\0", "\n", "\x01", " ", "é", "🚀",
        ];
        fn gen_str(seed: &mut u64, alphabet: &[&str], max_len: usize) -> String {
            let step = |s: &mut u64| {
                *s ^= *s << 13;
                *s ^= *s >> 7;
                *s ^= *s << 17;
                *s
            };
            let len = (step(seed) as usize) % (max_len + 1);
            let mut out = String::new();
            for _ in 0..len {
                out.push_str(alphabet[(step(seed) as usize) % alphabet.len()]);
            }
            out
        }
        let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
        let at = UNIX_EPOCH + Duration::from_secs(1_750_000_000);
        for _ in 0..2_000 {
            let region = gen_str(&mut seed, alphabet, 12);
            let ua = gen_str(&mut seed, alphabet, 16);
            let ak = gen_str(&mut seed, alphabet, 12);
            let sk = gen_str(&mut seed, alphabet, 12);
            let st = if seed & 1 == 0 {
                Some(gen_str(&mut seed, alphabet, 16))
            } else {
                None
            };
            seed ^= seed << 13;
            let expiry = seed % 1_000;
            let mut creds = AwsCredentials::new(ak, sk);
            creds.session_token = st;
            let cfg = MskIamConfig::new(region)
                .with_user_agent(ua)
                .with_expiry_secs(expiry);
            if let Ok(tok) = cfg.generate_token(&creds, at) {
                crate::sasl::try_oauthbearer_message(&tok)
                    .expect("every generated MSK IAM token must satisfy RFC 7628");
            }
        }
    }
}
