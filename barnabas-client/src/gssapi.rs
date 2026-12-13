//! Pure-Rust Kerberos 5 `SASL/GSSAPI` authentication (RFC 4120, RFC 4121,
//! RFC 4752) powered by [`kerbcore`] — zero C FFI, zero host `libkrb5`, zero
//! async runtime dependency, `#![forbid(unsafe_code)]`.
//!
//! Supports:
//! - MIT Kerberos keytab files (`0x0502`, on-disk or in-memory bytes)
//! - MIT Kerberos `FILE:` credential caches (`0x0504` / `0x0503`, on-disk or in-memory)
//! - Password-based `AS-REQ` / `AS-REP` (with `PA-ETYPE-INFO2` pre-auth)
//! - `krb5.conf` realm / KDC discovery (explicit KDC addresses override `krb5.conf`)
//! - RFC 4120 §7.2.2 TCP KDC exchanges natively over [`crate::Transport::tcp_framed_exchange`]
//!   (works identically on Glommio `io_uring`, Tokio, and deterministic simulators)
//! - In-memory TGT & per-broker service ticket caching with automatic expiry renewal
//! - RFC 4121 §4.1.1 mutual-auth `AP-REQ`/`AP-REP` + §4.2.4 `Wrap`/`Unwrap` +
//!   RFC 4752 §3.1 SASL security-layer negotiation (QOP auth-only).

use std::collections::HashMap;
use std::env;
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kerbcore::client::{
    build_ap_req_with_confounder, build_as_req, build_tgs_req_with_options, encode_pa_enc_ts_enc,
    pa_enc_timestamp, parse_ap_rep, parse_etype_info2, referral_realm, unix_to_kerberos_time,
    verify_ap_rep, verify_kdc_rep, AP_OPTS_MUTUAL_REQUIRED, KDC_OPT_CANONICALIZE,
    KDC_OPT_RENEWABLE_OK, KU_AP_REP_ENC_PART, KU_AS_REP_ENC_PART, KU_AS_REQ_PA_ENC_TS,
    KU_TGS_REP_ENC_PART, NT_PRINCIPAL, NT_SRV_INST, PA_ETYPE_INFO2,
};
use kerbcore::config::Krb5Config;
use kerbcore::der::{Der, TAG_SEQUENCE};
use kerbcore::gss::{
    initial_context_token, parse_initial_context_token, TOK_ID_AP_REP, TOK_ID_AP_REQ,
    TOK_ID_KRB_ERROR, TOK_ID_WRAP,
};
use kerbcore::keys::{Enctype, KerberosKey};
use kerbcore::messages::{KdcRep, KrbError, Ticket};
use kerbcore::types::{Checksum, EncryptedData, EncryptionKey, PaData, PrincipalName};
use subtle::ConstantTimeEq as _;
use zeroize::Zeroize as _;

use crate::timeout::with_timeout;
use crate::{Error, Result, Transport};

/// Maximum accepted keytab file size (1 MiB).
const MAX_KEYTAB_BYTES: usize = 1024 * 1024;
/// Maximum accepted MIT credential cache size (4 MiB).
const MAX_CCACHE_BYTES: usize = 4 * 1024 * 1024;
/// Maximum accepted Kerberos KDC TCP response body (1 MiB).
const MAX_KDC_RESPONSE_BYTES: usize = 1024 * 1024;
/// Maximum principal components accepted from untrusted keytab / ccache input.
const MAX_PRINCIPAL_COMPONENTS: usize = 64;
/// Maximum PBKDF2 iterations accepted from KDC `PA-ETYPE-INFO2` `s2kparams`.
const MAX_S2K_ITERATIONS: u32 = 1_000_000;
/// Maximum cross-realm referral hops (RFC 6806).
const MAX_REFERRAL_HOPS: usize = 4;
/// Safety margin before ticket `endtime` when deciding cache freshness.
const TICKET_EXPIRY_MARGIN_SECS: u64 = 60;

/// RFC 4121 §4.1.1 GSS-API authenticator checksum type (`0x8003`).
const GSS_AUTHENTICATOR_CKSUM_TYPE: i32 = 0x8003;
/// RFC 4121 §4.1.1 flags: MUTUAL (0x02) | REPLAY (0x04) | SEQUENCE (0x08) | INTEG (0x20).
const GSS_INIT_FLAGS: u32 = 0x02 | 0x04 | 0x08 | 0x20;

/// RFC 4121 Wrap token flags.
const WRAP_FLAG_SENT_BY_ACCEPTOR: u8 = 0x01;
const WRAP_FLAG_SEALED: u8 = 0x02;
const WRAP_FLAG_ACCEPTOR_SUBKEY: u8 = 0x04;

/// RFC 4121 §2 key usage numbers for Wrap tokens (`05 04`, both sealed and
/// integrity-only use `KG_USAGE_*_SEAL`; `23`/`25` are for MIC `04 04` only).
const KU_ACCEPTOR_WRAP: u32 = 22;
const KU_INITIATOR_WRAP: u32 = 24;

/// Preferred Kerberos encryption types requested from the KDC.
const PREFERRED_ETYPES: &[i32] = &[18, 17, 20, 19, 23];

/// `KDC_ERR_PREAUTH_REQUIRED` (RFC 4120 §7.5.9).
const KDC_ERR_PREAUTH_REQUIRED: i32 = 25;

/// Credential source for pure-Rust Kerberos 5 `SASL/GSSAPI`.
#[derive(Clone)]
pub enum GssapiCredentialsSource {
    /// MIT Kerberos keytab file path (`0x0502`).
    Keytab(PathBuf),
    /// In-memory MIT Kerberos keytab bytes (`0x0502`, zeroized on drop).
    KeytabBytes(Vec<u8>),
    /// MIT Kerberos `FILE:` credential cache path (`0x0504` / `0x0503`).
    /// If `None`, resolves `KRB5CCNAME` (stripping a `FILE:` prefix) or
    /// `/tmp/krb5cc_<uid>`.
    Ccache(Option<PathBuf>),
    /// In-memory MIT Kerberos credential cache bytes (zeroized on drop).
    CcacheBytes(Vec<u8>),
    /// Client password used for `AS-REQ` / `AS-REP` (zeroized on drop).
    Password(String),
}

impl Drop for GssapiCredentialsSource {
    fn drop(&mut self) {
        match self {
            Self::KeytabBytes(b) | Self::CcacheBytes(b) => b.zeroize(),
            Self::Password(p) => p.zeroize(),
            Self::Keytab(_) | Self::Ccache(_) => {}
        }
    }
}

impl fmt::Debug for GssapiCredentialsSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Keytab(p) => f.debug_tuple("Keytab").field(p).finish(),
            Self::KeytabBytes(b) => f
                .debug_struct("KeytabBytes")
                .field("len", &b.len())
                .field("bytes", &"<redacted>")
                .finish(),
            Self::Ccache(p) => f.debug_tuple("Ccache").field(p).finish(),
            Self::CcacheBytes(b) => f
                .debug_struct("CcacheBytes")
                .field("len", &b.len())
                .field("bytes", &"<redacted>")
                .finish(),
            Self::Password(_) => f.debug_tuple("Password").field(&"<redacted>").finish(),
        }
    }
}

#[derive(Clone)]
struct CachedTicket {
    ticket: Ticket,
    session_key: KerberosKey,
    crealm: String,
    cname: PrincipalName,
    endtime_unix: u64,
}

impl CachedTicket {
    fn is_fresh(&self, now_unix: u64) -> bool {
        self.endtime_unix > now_unix.saturating_add(TICKET_EXPIRY_MARGIN_SECS)
    }
}

#[derive(Default)]
struct TicketCache {
    tgt: Option<CachedTicket>,
    service_tickets: HashMap<(String, String, String), CachedTicket>,
}

/// Configuration for pure-Rust Kerberos 5 `SASL/GSSAPI` authentication.
///
/// Cheap to clone: shares an internal TGT + service-ticket cache across broker
/// connections so a multi-broker cluster reuses a single TGT and caches each
/// broker's service ticket until renewal.
#[derive(Clone)]
pub struct GssapiConfig {
    /// Service primary name (`sasl.kerberos.service.name`, default `"kafka"`).
    pub service_name: String,
    /// Client principal (e.g. `"alice@EXAMPLE.COM"`). Optional for `Ccache`
    /// sources, where the cache's default principal is used when omitted.
    pub principal: Option<String>,
    /// Explicit Kerberos realm (overrides principal suffix / `krb5.conf`).
    pub realm: Option<String>,
    /// Explicit KDC `host:port` endpoints (overrides `krb5.conf`).
    pub kdc_addrs: Vec<String>,
    /// Optional explicit `krb5.conf` path (defaults to `KRB5_CONFIG` or
    /// `/etc/krb5.conf`).
    pub krb5_conf: Option<PathBuf>,
    /// Optional broker hostname override used in the service principal
    /// `<service_name>/<host>@<realm>` instead of the TCP peer hostname.
    pub broker_host_override: Option<String>,
    /// Optional RFC 4752 authorization identity (`authzid`).
    pub authzid: Option<String>,
    /// Credential source (keytab, ccache, or password).
    pub source: GssapiCredentialsSource,
    cache: Arc<Mutex<TicketCache>>,
}

impl fmt::Debug for GssapiConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GssapiConfig")
            .field("service_name", &self.service_name)
            .field("principal", &self.principal)
            .field("realm", &self.realm)
            .field("kdc_addrs", &self.kdc_addrs)
            .field("krb5_conf", &self.krb5_conf)
            .field("broker_host_override", &self.broker_host_override)
            .field("authzid", &self.authzid)
            .field("source", &self.source)
            .finish()
    }
}

impl GssapiConfig {
    /// Creates a `SASL/GSSAPI` config authenticated with a MIT keytab file.
    #[must_use]
    pub fn keytab(principal: impl Into<String>, keytab_path: impl Into<PathBuf>) -> Self {
        Self::new(
            Some(principal.into()),
            GssapiCredentialsSource::Keytab(keytab_path.into()),
        )
    }

    /// Creates a `SASL/GSSAPI` config authenticated with in-memory keytab bytes.
    #[must_use]
    pub fn keytab_bytes(principal: impl Into<String>, keytab: Vec<u8>) -> Self {
        Self::new(
            Some(principal.into()),
            GssapiCredentialsSource::KeytabBytes(keytab),
        )
    }

    /// Creates a `SASL/GSSAPI` config using a MIT `FILE:` credential cache
    /// (`None` resolves `KRB5CCNAME` or `/tmp/krb5cc_<uid>`).
    #[must_use]
    pub fn ccache(ccache_path: Option<PathBuf>) -> Self {
        Self::new(None, GssapiCredentialsSource::Ccache(ccache_path))
    }

    /// Creates a `SASL/GSSAPI` config using in-memory MIT credential cache bytes.
    #[must_use]
    pub fn ccache_bytes(ccache: Vec<u8>) -> Self {
        Self::new(None, GssapiCredentialsSource::CcacheBytes(ccache))
    }

    /// Creates a `SASL/GSSAPI` config using a principal and password (`AS-REQ`).
    #[must_use]
    pub fn password(principal: impl Into<String>, password: impl Into<String>) -> Self {
        Self::new(
            Some(principal.into()),
            GssapiCredentialsSource::Password(password.into()),
        )
    }

    fn new(principal: Option<String>, source: GssapiCredentialsSource) -> Self {
        Self {
            service_name: String::from("kafka"),
            principal,
            realm: None,
            kdc_addrs: Vec::new(),
            krb5_conf: None,
            broker_host_override: None,
            authzid: None,
            source,
            cache: Arc::new(Mutex::new(TicketCache::default())),
        }
    }

    /// Sets the Kafka Kerberos service name (`sasl.kerberos.service.name`, default `"kafka"`).
    #[must_use]
    pub fn with_service_name(mut self, service_name: impl Into<String>) -> Self {
        self.service_name = service_name.into();
        self
    }

    /// Sets an explicit client principal (useful when overriding a ccache default).
    #[must_use]
    pub fn with_principal(mut self, principal: impl Into<String>) -> Self {
        self.principal = Some(principal.into());
        self
    }

    /// Sets an explicit Kerberos realm.
    #[must_use]
    pub fn with_realm(mut self, realm: impl Into<String>) -> Self {
        self.realm = Some(realm.into());
        self
    }

    /// Adds an explicit KDC `host:port` endpoint (defaults port to `88` if omitted).
    #[must_use]
    pub fn with_kdc(mut self, addr: impl Into<String>) -> Self {
        self.kdc_addrs.push(normalize_kdc_addr(&addr.into()));
        self
    }

    /// Sets an explicit `krb5.conf` file path.
    #[must_use]
    pub fn with_krb5_conf(mut self, path: impl Into<PathBuf>) -> Self {
        self.krb5_conf = Some(path.into());
        self
    }

    /// Overrides the broker hostname used in the SPN (`<service>/<host>@<realm>`).
    #[must_use]
    pub fn with_broker_host(mut self, host: impl Into<String>) -> Self {
        self.broker_host_override = Some(host.into());
        self
    }

    /// Sets an optional RFC 4752 authorization identity (`authzid`).
    #[must_use]
    pub fn with_authzid(mut self, authzid: impl Into<String>) -> Self {
        self.authzid = Some(authzid.into());
        self
    }
}

/// Complete sans-IO per-connection RFC 4752 / RFC 4121 GSS-API initiator state.
pub(crate) struct GssapiInitiator {
    service_session_key: KerberosKey,
    init_subkey: KerberosKey,
    ctime: String,
    cusec: i32,
    init_seq: u32,
    ctx_key: Option<KerberosKey>,
    use_acceptor_subkey: bool,
    authzid: Option<String>,
}

impl GssapiInitiator {
    /// Acquires (or reuses cached) Kerberos service ticket for `broker_addr`
    /// and returns `(initiator, initial_gss_ap_req_token)`.
    pub(crate) async fn start<T: Transport>(
        transport: &T,
        config: &GssapiConfig,
        broker_addr: &str,
        timeout: Duration,
    ) -> Result<(Self, Vec<u8>)> {
        let service_ticket =
            acquire_service_ticket(transport, config, broker_addr, timeout).await?;

        let (ctime, cusec) = current_kerberos_time();
        let enctype = service_ticket.session_key.enctype();
        let mut subkey_bytes = vec![0u8; enctype.key_len()];
        getrandom::fill(&mut subkey_bytes)
            .map_err(|e| Error::Sasl(format!("OS CSPRNG failed for Kerberos subkey: {e}")))?;
        let init_subkey = KerberosKey::new(enctype, subkey_bytes.clone())
            .map_err(|e| Error::Sasl(format!("Kerberos subkey construction failed: {e:?}")))?;
        let subkey_wire = EncryptionKey {
            keytype: enctype.to_i32(),
            keyvalue: subkey_bytes,
        };

        let mut seq_raw = [0u8; 4];
        getrandom::fill(&mut seq_raw)
            .map_err(|e| Error::Sasl(format!("OS CSPRNG failed for Kerberos seq: {e}")))?;
        // Keep sequence number positive in signed 31-bit range for maximum JGSS/MIT compat.
        let init_seq = (u32::from_be_bytes(seq_raw) & 0x7FFF_FFFF).max(1);

        let mut confounder = vec![0u8; enctype.confounder_len()];
        getrandom::fill(&mut confounder)
            .map_err(|e| Error::Sasl(format!("OS CSPRNG failed for AP-REQ confounder: {e}")))?;

        let mut gss_cksum_body = [0u8; 24];
        gss_cksum_body[0..4].copy_from_slice(&16u32.to_le_bytes());
        gss_cksum_body[20..24].copy_from_slice(&GSS_INIT_FLAGS.to_le_bytes());
        let gss_cksum = Checksum {
            cksumtype: GSS_AUTHENTICATOR_CKSUM_TYPE,
            checksum: gss_cksum_body.to_vec(),
        };

        let ap_req = build_ap_req_with_confounder(
            &service_ticket.ticket,
            &service_ticket.session_key,
            &service_ticket.crealm,
            &service_ticket.cname,
            &ctime,
            cusec,
            AP_OPTS_MUTUAL_REQUIRED,
            Some(&gss_cksum),
            Some(&subkey_wire),
            Some(init_seq),
            &confounder,
        );
        let init_token = initial_context_token(TOK_ID_AP_REQ, &ap_req);

        Ok((
            Self {
                service_session_key: service_ticket.session_key,
                init_subkey,
                ctime,
                cusec,
                init_seq,
                ctx_key: None,
                use_acceptor_subkey: false,
                authzid: config.authzid.clone(),
            },
            init_token,
        ))
    }

    /// Processes the broker's `AP-REP` GSS initial context token, verifies
    /// mutual authentication (`ctime`/`cusec`), and selects the active context
    /// key (`acceptor_subkey` if present, otherwise `init_subkey`).
    pub(crate) fn verify_server_ap_rep(&mut self, server_token: &[u8]) -> Result<()> {
        let (tok_id, inner) = parse_initial_context_token(server_token).map_err(|e| {
            Error::Sasl(format!(
                "GSSAPI server mutual-auth token malformed: {e:?}"
            ))
        })?;
        if tok_id == TOK_ID_KRB_ERROR {
            let detail = match KrbError::decode(&inner) {
                Ok(ke) => format!(
                    "KRB-ERROR code={} text={:?}",
                    ke.error_code, ke.e_text
                ),
                Err(_) => String::from("undecodable KRB-ERROR"),
            };
            return Err(Error::Sasl(format!(
                "GSSAPI broker rejected AP-REQ: {detail}"
            )));
        }
        if tok_id != TOK_ID_AP_REP {
            return Err(Error::Sasl(format!(
                "GSSAPI expected AP-REP token (0x0200), got 0x{:02x}{:02x}",
                tok_id[0], tok_id[1]
            )));
        }
        let enc = parse_ap_rep(&inner)
            .map_err(|e| Error::Sasl(format!("GSSAPI AP-REP DER decode failed: {e:?}")))?;
        let plain = self
            .service_session_key
            .decrypt(KU_AP_REP_ENC_PART, &enc.cipher)
            .map_err(|e| Error::Sasl(format!("GSSAPI AP-REP decrypt failed: {e:?}")))?;
        let ap_rep = verify_ap_rep(&plain, &self.ctime, self.cusec).map_err(|e| {
            Error::Sasl(format!(
                "GSSAPI AP-REP mutual-auth verification failed: {e:?}"
            ))
        })?;

        if let Some(sub) = ap_rep.subkey {
            let key = KerberosKey::from_i32(sub.keytype, sub.keyvalue).map_err(|e| {
                Error::Sasl(format!(
                    "GSSAPI acceptor subkey enctype {} unsupported: {e:?}",
                    sub.keytype
                ))
            })?;
            self.ctx_key = Some(key);
            self.use_acceptor_subkey = true;
        } else {
            self.ctx_key = Some(self.init_subkey.clone());
            self.use_acceptor_subkey = false;
        }
        Ok(())
    }

    /// Processes the broker's RFC 4752 §3.1 security-layer offer (`GSS_Wrap`
    /// over 4 bytes `[qop_mask, max_buf_24bit]`) and builds the client's
    /// RFC 4752 §3.1 wrapped response selecting QOP=auth-only (`0x01`) +
    /// optional `authzid`.
    pub(crate) fn negotiate_security_layer(&self, server_wrap_token: &[u8]) -> Result<Vec<u8>> {
        let ctx_key = self.ctx_key.as_ref().ok_or_else(|| {
            Error::Sasl(String::from(
                "GSSAPI security layer negotiation called before AP-REP verification",
            ))
        })?;
        let offer = rfc4121_unwrap(ctx_key, server_wrap_token, true)
            .map_err(|e| Error::Sasl(format!("GSSAPI server Wrap token invalid: {e}")))?;
        if offer.len() != 4 {
            return Err(Error::Sasl(format!(
                "GSSAPI RFC 4752 server security-layer offer must be 4 bytes, got {}",
                offer.len()
            )));
        }
        let qop_mask = offer[0];
        if (qop_mask & 0x01) == 0 {
            return Err(Error::Sasl(format!(
                "GSSAPI broker requires unsupported SASL QOP mask 0x{qop_mask:02x} (auth-only 0x01 not offered)"
            )));
        }

        let authzid_bytes = self.authzid.as_deref().unwrap_or("").as_bytes();
        let mut reply = Vec::with_capacity(4 + authzid_bytes.len());
        // Selected QOP = 0x01 (auth-only, no SASL security layer) + max_buffer = 0.
        reply.extend_from_slice(&[0x01, 0x00, 0x00, 0x00]);
        reply.extend_from_slice(authzid_bytes);

        Ok(rfc4121_wrap_integrity(
            ctx_key,
            u64::from(self.init_seq),
            &reply,
            false,
            self.use_acceptor_subkey,
        ))
    }
}

/// RFC 4121 §4.2.4 / §4.2.6.2 integrity-only Wrap token (`Sealed = 0`).
///
/// Explicitly zeroes BOTH `EC` (bytes 4..6) and `RRC` (bytes 6..8) in the
/// 16-octet header before computing the checksum over `plaintext || header`,
/// then sets `EC = checksum.len()` and `RRC = 0` in the transmitted header
/// (required for full interoperability with OpenJDK JGSS and MIT krb5).
pub(crate) fn rfc4121_wrap_integrity(
    key: &KerberosKey,
    seq: u64,
    plaintext: &[u8],
    is_acceptor: bool,
    acceptor_subkey: bool,
) -> Vec<u8> {
    let mut flags = 0u8;
    if is_acceptor {
        flags |= WRAP_FLAG_SENT_BY_ACCEPTOR;
    }
    if acceptor_subkey {
        flags |= WRAP_FLAG_ACCEPTOR_SUBKEY;
    }
    let usage = if is_acceptor {
        KU_ACCEPTOR_WRAP
    } else {
        KU_INITIATOR_WRAP
    };

    let mut header_zero = [0u8; 16];
    header_zero[0..2].copy_from_slice(&TOK_ID_WRAP);
    header_zero[2] = flags;
    header_zero[3] = 0xFF;
    header_zero[8..16].copy_from_slice(&seq.to_be_bytes());

    let mut to_sign = Vec::with_capacity(plaintext.len() + 16);
    to_sign.extend_from_slice(plaintext);
    to_sign.extend_from_slice(&header_zero);
    let cksum = key.checksum(usage, &to_sign);

    let mut header_wire = header_zero;
    let ec = u16::try_from(cksum.len()).unwrap_or(0);
    header_wire[4..6].copy_from_slice(&ec.to_be_bytes());

    let mut out = Vec::with_capacity(16 + plaintext.len() + cksum.len());
    out.extend_from_slice(&header_wire);
    out.extend_from_slice(plaintext);
    out.extend_from_slice(&cksum);
    out
}

/// RFC 4121 §4.2.4 / §4.2.6.2 Wrap token verifier (supports both integrity-only
/// and confidentiality-sealed tokens, plus arbitrary `RRC` rotation).
pub(crate) fn rfc4121_unwrap(
    key: &KerberosKey,
    token: &[u8],
    expect_acceptor: bool,
) -> std::result::Result<Vec<u8>, String> {
    if token.len() < 16 {
        return Err(format!("Wrap token too short ({} bytes)", token.len()));
    }
    if token[0..2] != TOK_ID_WRAP {
        return Err(format!(
            "unexpected GSS TOK_ID 0x{:02x}{:02x} (expected 0x0504)",
            token[0], token[1]
        ));
    }
    let flags = token[2];
    if token[3] != 0xFF {
        return Err(format!("invalid Wrap filler byte 0x{:02x}", token[3]));
    }
    let sender_is_acceptor = (flags & WRAP_FLAG_SENT_BY_ACCEPTOR) != 0;
    if sender_is_acceptor != expect_acceptor {
        return Err(format!(
            "Wrap token direction mismatch (sent_by_acceptor={sender_is_acceptor}, expected={expect_acceptor})"
        ));
    }

    if (flags & WRAP_FLAG_SEALED) != 0 {
        return kerbcore::gss::unwrap(key, token)
            .map_err(|e| format!("sealed Wrap decrypt failed: {e:?}"));
    }

    let ec = usize::from(u16::from_be_bytes([token[4], token[5]]));
    let rrc = usize::from(u16::from_be_bytes([token[6], token[7]]));
    let body = &token[16..];
    let unrotated = rotate_left(body, rrc);

    let usage = if sender_is_acceptor {
        KU_ACCEPTOR_WRAP
    } else {
        KU_INITIATOR_WRAP
    };
    let default_mac_len = key.checksum(usage, &[]).len();
    let mac_len = if ec == 0 { default_mac_len } else { ec };
    if mac_len == 0 || unrotated.len() < mac_len {
        return Err(format!(
            "Wrap body too short ({} bytes) for checksum ({mac_len} bytes)",
            unrotated.len()
        ));
    }
    let (plaintext, got_cksum) = unrotated.split_at(unrotated.len() - mac_len);

    // RFC 4121 §4.2.4: both EC (4..6) and RRC (6..8) are zeroed when computing the MIC.
    let mut header_zero = [0u8; 16];
    header_zero.copy_from_slice(&token[..16]);
    header_zero[4..8].fill(0);

    let mut to_sign = Vec::with_capacity(plaintext.len() + 16);
    to_sign.extend_from_slice(plaintext);
    to_sign.extend_from_slice(&header_zero);
    let expected = key.checksum(usage, &to_sign);
    if !bool::from(expected.as_slice().ct_eq(got_cksum)) {
        return Err(String::from("Wrap token integrity checksum mismatch"));
    }
    Ok(plaintext.to_vec())
}

fn rotate_left(data: &[u8], n: usize) -> Vec<u8> {
    if data.is_empty() {
        return Vec::new();
    }
    let shift = n % data.len();
    let mut out = Vec::with_capacity(data.len());
    out.extend_from_slice(&data[shift..]);
    out.extend_from_slice(&data[..shift]);
    out
}

// ── Ticket Acquisition & Caching ─────────────────────────────────────────────

async fn acquire_service_ticket<T: Transport>(
    transport: &T,
    config: &GssapiConfig,
    broker_addr: &str,
    timeout: Duration,
) -> Result<CachedTicket> {
    let now_unix = now_unix_secs();
    let broker_host = config
        .broker_host_override
        .as_deref()
        .unwrap_or_else(|| extract_host(broker_addr));
    if broker_host.is_empty() {
        return Err(Error::Sasl(format!(
            "cannot determine Kerberos broker hostname from `{broker_addr}`"
        )));
    }

    let krb5_conf = load_krb5_conf(config.krb5_conf.as_ref());

    // 1. Check in-memory service ticket cache first.
    let hint_realm = resolve_hint_realm(config, krb5_conf.as_ref(), broker_host);
    if let Some(ref svc_realm) = hint_realm {
        let key = (
            config.service_name.clone(),
            broker_host.to_owned(),
            svc_realm.clone(),
        );
        if let Ok(guard) = config.cache.lock() {
            if let Some(cached) = guard.service_tickets.get(&key) {
                if cached.is_fresh(now_unix) {
                    return Ok(cached.clone());
                }
            }
        }
    }

    // 2. If backed by a ccache, check if the ccache already has a fresh service ticket.
    let mut ccache_tgt: Option<CachedTicket> = None;
    if let Some(cc_bytes) = load_ccache_bytes(&config.source)? {
        let parsed = parse_ccache(&cc_bytes)
            .map_err(|e| Error::Sasl(format!("Kerberos ccache parse failed: {e}")))?;
        let wanted_realm = hint_realm
            .clone()
            .unwrap_or_else(|| parsed.default_principal.realm.clone());
        let expected_client = config
            .principal
            .as_deref()
            .map(|p| parse_principal_str(p, Some(&parsed.default_principal.realm)))
            .transpose()
            .map_err(Error::Sasl)?;

        for cred in &parsed.credentials {
            if !cred.is_fresh(now_unix) {
                continue;
            }
            if let Some((ref comps, ref crealm)) = expected_client {
                if &cred.cname.name_string != comps || &cred.crealm != crealm {
                    continue;
                }
            }
            // Exact service ticket hit in ccache -> zero KDC calls!
            if cred.server_components.len() == 2
                && cred.server_components[0] == config.service_name
                && cred.server_components[1].eq_ignore_ascii_case(broker_host)
                && (wanted_realm.is_empty() || cred.server_realm == wanted_realm)
            {
                let cached = CachedTicket {
                    ticket: cred.ticket.clone(),
                    session_key: cred.session_key.clone(),
                    crealm: cred.crealm.clone(),
                    cname: cred.cname.clone(),
                    endtime_unix: cred.endtime_unix,
                };
                if let Ok(mut guard) = config.cache.lock() {
                    guard.service_tickets.insert(
                        (
                            config.service_name.clone(),
                            broker_host.to_owned(),
                            cred.server_realm.clone(),
                        ),
                        cached.clone(),
                    );
                }
                return Ok(cached);
            }
            // Capture TGT from ccache for TGS-REQ fallback.
            if ccache_tgt.is_none()
                && cred.server_components.len() == 2
                && cred.server_components[0] == "krbtgt"
                && cred.server_components[1] == cred.crealm
            {
                ccache_tgt = Some(CachedTicket {
                    ticket: cred.ticket.clone(),
                    session_key: cred.session_key.clone(),
                    crealm: cred.crealm.clone(),
                    cname: cred.cname.clone(),
                    endtime_unix: cred.endtime_unix,
                });
            }
        }
    }

    // 3. Ensure we hold a fresh TGT (cache -> ccache -> KDC AS-REQ).
    let tgt = {
        let cached_tgt = config
            .cache
            .lock()
            .ok()
            .and_then(|g| g.tgt.as_ref().filter(|t| t.is_fresh(now_unix)).cloned());
        if let Some(t) = cached_tgt {
            t
        } else if let Some(t) = ccache_tgt {
            if let Ok(mut guard) = config.cache.lock() {
                guard.tgt = Some(t.clone());
            }
            t
        } else {
            let fresh = acquire_tgt_via_as(transport, config, krb5_conf.as_ref(), timeout).await?;
            if let Ok(mut guard) = config.cache.lock() {
                guard.tgt = Some(fresh.clone());
            }
            fresh
        }
    };

    // 4. Perform TGS-REQ (with RFC 6806 cross-realm referrals) for service_name/broker_host.
    let target_realm = config
        .realm
        .clone()
        .or_else(|| {
            krb5_conf
                .as_ref()
                .and_then(|c| c.realm_for_host(broker_host).map(ToOwned::to_owned))
        })
        .unwrap_or_else(|| tgt.crealm.clone());

    let svc_ticket = acquire_service_ticket_via_tgs(
        transport,
        config,
        krb5_conf.as_ref(),
        &tgt,
        &target_realm,
        broker_host,
        timeout,
    )
    .await?;

    if let Ok(mut guard) = config.cache.lock() {
        guard.service_tickets.insert(
            (
                config.service_name.clone(),
                broker_host.to_owned(),
                target_realm,
            ),
            svc_ticket.clone(),
        );
    }

    Ok(svc_ticket)
}

async fn acquire_tgt_via_as<T: Transport>(
    transport: &T,
    config: &GssapiConfig,
    krb5_conf: Option<&Krb5Config>,
    timeout: Duration,
) -> Result<CachedTicket> {
    let default_realm = config
        .realm
        .as_deref()
        .or_else(|| krb5_conf.and_then(Krb5Config::default_realm));
    let principal_str = config.principal.as_deref().ok_or_else(|| {
        Error::Sasl(String::from(
            "GSSAPI requires `principal` when no fresh TGT is present in ccache",
        ))
    })?;
    let (components, realm) =
        parse_principal_str(principal_str, default_realm).map_err(Error::Sasl)?;
    let cname = PrincipalName {
        name_type: NT_PRINCIPAL,
        name_string: components.clone(),
    };
    let kdcs = resolve_kdc_addrs(config, krb5_conf, &realm)?;

    let keytab_entries = match &config.source {
        GssapiCredentialsSource::Keytab(path) => {
            let bytes = read_bounded_file(path, MAX_KEYTAB_BYTES, "Kerberos keytab")?;
            Some(
                parse_keytab(&bytes)
                    .map_err(|e| Error::Sasl(format!("Kerberos keytab parse failed: {e}")))?,
            )
        }
        GssapiCredentialsSource::KeytabBytes(bytes) => Some(
            parse_keytab(bytes)
                .map_err(|e| Error::Sasl(format!("Kerberos keytab parse failed: {e}")))?,
        ),
        GssapiCredentialsSource::Password(_) => None,
        GssapiCredentialsSource::Ccache(_) | GssapiCredentialsSource::CcacheBytes(_) => {
            return Err(Error::Sasl(String::from(
                "Kerberos ccache does not contain a fresh TGT or matching service ticket",
            )));
        }
    };

    let now_unix = now_unix_secs();
    let till = unix_to_kerberos_time(now_unix + 86_400);

    // Choose initial key (for keytab we can pre-authenticate immediately; for password start without PA-ENC-TIMESTAMP to discover KDC salt/etype).
    let initial_key: Option<KerberosKey> = if let Some(ref entries) = keytab_entries {
        Some(select_keytab_key(entries, &realm, &components, None)?)
    } else {
        None
    };

    let mut current_key = initial_key;
    for attempt in 0..2 {
        let nonce = random_nonce()?;
        let (ctime, cusec) = current_kerberos_time();
        let padata = if let Some(ref key) = current_key {
            let ts_der = encode_pa_enc_ts_enc(&ctime, cusec);
            let enc = EncryptedData {
                etype: key.enctype().to_i32(),
                kvno: None,
                cipher: key.encrypt(KU_AS_REQ_PA_ENC_TS, &ts_der),
            };
            vec![pa_enc_timestamp(&enc)]
        } else {
            Vec::new()
        };
        let etypes: Vec<i32> = if let Some(ref key) = current_key {
            let mut v = vec![key.enctype().to_i32()];
            for &e in PREFERRED_ETYPES {
                if !v.contains(&e) {
                    v.push(e);
                }
            }
            v
        } else {
            PREFERRED_ETYPES.to_vec()
        };

        let as_req = build_as_req(&realm, &cname, nonce, &till, &etypes, padata);
        let reply = kdc_exchange(transport, &kdcs, &as_req, timeout).await?;

        if let Ok(as_rep) = KdcRep::decode(&reply) {
            let decrypt_key = match (&current_key, &config.source, &keytab_entries) {
                (Some(k), _, _) if k.enctype().to_i32() == as_rep.enc_part.etype => k.clone(),
                (_, _, Some(entries)) => {
                    select_keytab_key(entries, &realm, &components, Some(&[as_rep.enc_part.etype]))?
                }
                (_, GssapiCredentialsSource::Password(pw), None) => {
                    derive_password_key(
                        pw,
                        &realm,
                        &components,
                        as_rep.enc_part.etype,
                        &as_rep.padata,
                    )?
                }
                _ => {
                    return Err(Error::Sasl(format!(
                        "no key available for AS-REP enctype {}",
                        as_rep.enc_part.etype
                    )));
                }
            };

            let plain = decrypt_key
                .decrypt(KU_AS_REP_ENC_PART, &as_rep.enc_part.cipher)
                .or_else(|_| decrypt_key.decrypt(KU_TGS_REP_ENC_PART, &as_rep.enc_part.cipher))
                .map_err(|e| Error::Sasl(format!("AS-REP decrypt failed: {e:?}")))?;
            let enc_part = verify_kdc_rep(&plain, nonce)
                .map_err(|e| Error::Sasl(format!("AS-REP verification failed: {e:?}")))?;
            let session_key =
                KerberosKey::from_i32(enc_part.key.keytype, enc_part.key.keyvalue).map_err(
                    |e| Error::Sasl(format!("TGT session key unsupported: {e:?}")),
                )?;
            let endtime_unix = parse_kerberos_time(&enc_part.endtime).unwrap_or(now_unix + 3600);
            return Ok(CachedTicket {
                ticket: as_rep.ticket,
                session_key,
                crealm: as_rep.crealm,
                cname: as_rep.cname,
                endtime_unix,
            });
        }

        let krb_err = KrbError::decode(&reply)
            .map_err(|e| Error::Sasl(format!("KDC AS response malformed: {e:?}")))?;
        if krb_err.error_code == KDC_ERR_PREAUTH_REQUIRED && attempt == 0 {
            let method_data = krb_err
                .e_data
                .as_deref()
                .map(decode_method_data)
                .transpose()
                .map_err(Error::Sasl)?
                .unwrap_or_default();

            let kdc_etypes = extract_etype_info2_list(&method_data);
            if let Some(ref entries) = keytab_entries {
                let wanted: Vec<i32> = kdc_etypes.iter().map(|e| e.etype).collect();
                let filter = if wanted.is_empty() {
                    None
                } else {
                    Some(wanted.as_slice())
                };
                current_key = Some(select_keytab_key(entries, &realm, &components, filter)?);
                continue;
            }
            if let GssapiCredentialsSource::Password(ref pw) = config.source {
                let chosen = kdc_etypes
                    .iter()
                    .find(|e| Enctype::from_i32(e.etype).is_some())
                    .map(|e| e.etype)
                    .unwrap_or(18);
                current_key = Some(derive_password_key(
                    pw,
                    &realm,
                    &components,
                    chosen,
                    &method_data,
                )?);
                continue;
            }
        }
        return Err(Error::Sasl(format!(
            "KDC AS-REQ failed: code={} text={:?}",
            krb_err.error_code, krb_err.e_text
        )));
    }

    Err(Error::Sasl(String::from(
        "KDC AS-REQ failed after pre-authentication retry",
    )))
}

async fn acquire_service_ticket_via_tgs<T: Transport>(
    transport: &T,
    config: &GssapiConfig,
    krb5_conf: Option<&Krb5Config>,
    initial_tgt: &CachedTicket,
    target_realm: &str,
    broker_host: &str,
    timeout: Duration,
) -> Result<CachedTicket> {
    let sname = PrincipalName {
        name_type: NT_SRV_INST,
        name_string: vec![config.service_name.clone(), broker_host.to_owned()],
    };
    let mut current_tgt = initial_tgt.clone();
    let mut current_realm = target_realm.to_owned();
    let now_unix = now_unix_secs();
    let till = unix_to_kerberos_time(now_unix + 86_400);

    for _hop in 0..=MAX_REFERRAL_HOPS {
        let kdcs = resolve_kdc_addrs(config, krb5_conf, &current_realm)?;
        let nonce = random_nonce()?;
        let (ctime, cusec) = current_kerberos_time();
        let mut confounder = vec![0u8; current_tgt.session_key.enctype().confounder_len()];
        getrandom::fill(&mut confounder)
            .map_err(|e| Error::Sasl(format!("OS CSPRNG failed for TGS-REQ confounder: {e}")))?;

        let tgs_req = build_tgs_req_with_options(
            &current_realm,
            &sname,
            &current_tgt.ticket,
            &current_tgt.session_key,
            &current_tgt.crealm,
            &current_tgt.cname,
            nonce,
            &till,
            PREFERRED_ETYPES,
            &ctime,
            cusec,
            KDC_OPT_CANONICALIZE | KDC_OPT_RENEWABLE_OK,
            &confounder,
        )
        .map_err(|e| Error::Sasl(format!("build TGS-REQ failed: {e:?}")))?;

        let reply = kdc_exchange(transport, &kdcs, &tgs_req, timeout).await?;
        let tgs_rep = match KdcRep::decode(&reply) {
            Ok(r) => r,
            Err(_) => {
                if let Ok(ke) = KrbError::decode(&reply) {
                    return Err(Error::Sasl(format!(
                        "KDC TGS-REQ for {}/{}@{} failed: code={} text={:?}",
                        config.service_name, broker_host, current_realm, ke.error_code, ke.e_text
                    )));
                }
                return Err(Error::Sasl(String::from("KDC TGS response malformed")));
            }
        };

        let plain = current_tgt
            .session_key
            .decrypt(KU_TGS_REP_ENC_PART, &tgs_rep.enc_part.cipher)
            .map_err(|e| Error::Sasl(format!("TGS-REP decrypt failed: {e:?}")))?;
        let enc_part = verify_kdc_rep(&plain, nonce)
            .map_err(|e| Error::Sasl(format!("TGS-REP verification failed: {e:?}")))?;
        let session_key = KerberosKey::from_i32(enc_part.key.keytype, enc_part.key.keyvalue)
            .map_err(|e| Error::Sasl(format!("service session key unsupported: {e:?}")))?;
        let endtime_unix = parse_kerberos_time(&enc_part.endtime).unwrap_or(now_unix + 3600);

        let ticket = CachedTicket {
            ticket: tgs_rep.ticket,
            session_key,
            crealm: tgs_rep.crealm,
            cname: tgs_rep.cname,
            endtime_unix,
        };

        if let Some(next_realm) = referral_realm(&enc_part.sname, &sname) {
            if !next_realm.eq_ignore_ascii_case(&current_realm) {
                current_tgt = ticket;
                current_realm = next_realm;
                continue;
            }
        }
        return Ok(ticket);
    }

    Err(Error::Sasl(String::from(
        "Kerberos cross-realm referral hop limit exceeded",
    )))
}

async fn kdc_exchange<T: Transport>(
    transport: &T,
    kdc_addrs: &[String],
    request_der: &[u8],
    timeout: Duration,
) -> Result<Vec<u8>> {
    let mut last_err = String::from("no KDC addresses configured");
    for addr in kdc_addrs {
        match with_timeout::<T, _>(
            timeout,
            transport.tcp_framed_exchange(addr, request_der, MAX_KDC_RESPONSE_BYTES),
        )
        .await
        {
            Some(Ok(reply)) => return Ok(reply),
            Some(Err(e)) => last_err = format!("KDC {addr}: {e}"),
            None => last_err = format!("KDC {addr}: timed out"),
        }
    }
    Err(Error::Sasl(format!(
        "Kerberos KDC exchange failed: {last_err}"
    )))
}

// ── Keytab & Ccache Parsers (Pure Rust, Zero-Panic, Bounds-Checked) ──────────

#[derive(Clone)]
struct KeytabEntry {
    realm: String,
    components: Vec<String>,
    kvno: u32,
    keytype: i32,
    key: Vec<u8>,
}

impl Drop for KeytabEntry {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}

fn parse_keytab(bytes: &[u8]) -> std::result::Result<Vec<KeytabEntry>, String> {
    if bytes.len() > MAX_KEYTAB_BYTES {
        return Err(format!("keytab exceeds {MAX_KEYTAB_BYTES} bytes"));
    }
    if bytes.len() < 2 {
        return Err(String::from("keytab too short"));
    }
    if bytes[0] != 0x05 || (bytes[1] != 0x02 && bytes[1] != 0x01) {
        return Err(format!(
            "unsupported keytab version 0x{:02x}{:02x}",
            bytes[0], bytes[1]
        ));
    }

    let mut pos = 2usize;
    let mut entries = Vec::new();
    while pos < bytes.len() {
        if pos + 4 > bytes.len() {
            return Err(String::from("truncated keytab record length"));
        }
        let rec_len = i32::from_be_bytes([
            bytes[pos],
            bytes[pos + 1],
            bytes[pos + 2],
            bytes[pos + 3],
        ]);
        pos += 4;
        if rec_len == 0 {
            break;
        }
        if rec_len < 0 {
            let hole = usize::try_from(rec_len.unsigned_abs()).unwrap_or(usize::MAX);
            pos = pos
                .checked_add(hole)
                .filter(|&end| end <= bytes.len())
                .ok_or_else(|| String::from("keytab deleted hole exceeds file length"))?;
            continue;
        }
        let entry_len = rec_len as usize;
        let end = pos
            .checked_add(entry_len)
            .filter(|&e| e <= bytes.len())
            .ok_or_else(|| String::from("keytab entry extends past EOF"))?;
        let entry = &bytes[pos..end];
        pos = end;

        let mut p = 0usize;
        let num_components = usize::from(read_be_u16(entry, &mut p)?);
        if num_components == 0 || num_components > MAX_PRINCIPAL_COMPONENTS {
            return Err(format!("invalid keytab component count {num_components}"));
        }
        let realm = read_u16_utf8(entry, &mut p)?;
        let mut components = Vec::with_capacity(num_components);
        for _ in 0..num_components {
            components.push(read_u16_utf8(entry, &mut p)?);
        }
        let _name_type = read_be_u32(entry, &mut p)?;
        let _timestamp = read_be_u32(entry, &mut p)?;
        let vno8 = read_u8(entry, &mut p)?;
        let keytype = i32::from(read_be_u16(entry, &mut p)?);
        let key_len = usize::from(read_be_u16(entry, &mut p)?);
        let key = read_slice(entry, &mut p, key_len)?.to_vec();
        let kvno = if p + 4 <= entry.len() {
            let vno32 = read_be_u32(entry, &mut p)?;
            if vno32 != 0 {
                vno32
            } else {
                u32::from(vno8)
            }
        } else {
            u32::from(vno8)
        };

        entries.push(KeytabEntry {
            realm,
            components,
            kvno,
            keytype,
            key,
        });
    }
    Ok(entries)
}

fn enctype_rank(etype: i32) -> u8 {
    match etype {
        18 => 5, // AES256-CTS-HMAC-SHA1-96
        20 => 4, // AES256-CTS-HMAC-SHA384-192
        17 => 3, // AES128-CTS-HMAC-SHA1-96
        19 => 2, // AES128-CTS-HMAC-SHA256-128
        23 => 1, // RC4-HMAC
        _ => 0,
    }
}

fn select_keytab_key(
    entries: &[KeytabEntry],
    realm: &str,
    components: &[String],
    allowed_etypes: Option<&[i32]>,
) -> Result<KerberosKey> {
    let mut matching: Vec<&KeytabEntry> = entries
        .iter()
        .filter(|e| {
            e.realm == realm
                && e.components == components
                && Enctype::from_i32(e.keytype).is_some()
                && allowed_etypes.is_none_or(|list| list.contains(&e.keytype))
        })
        .collect();
    matching.sort_by(|a, b| {
        b.kvno
            .cmp(&a.kvno)
            .then_with(|| enctype_rank(b.keytype).cmp(&enctype_rank(a.keytype)))
    });
    let best = matching.first().ok_or_else(|| {
        Error::Sasl(format!(
            "no matching supported keytab entry for {}@{}",
            components.join("/"),
            realm
        ))
    })?;
    KerberosKey::from_i32(best.keytype, best.key.clone()).map_err(|e| {
        Error::Sasl(format!(
            "keytab entry enctype {} invalid: {e:?}",
            best.keytype
        ))
    })
}

struct CcachePrincipal {
    name_type: i32,
    realm: String,
    components: Vec<String>,
}

struct CcacheCredential {
    crealm: String,
    cname: PrincipalName,
    server_realm: String,
    server_components: Vec<String>,
    session_key: KerberosKey,
    endtime_unix: u64,
    ticket: Ticket,
}

impl CcacheCredential {
    fn is_fresh(&self, now_unix: u64) -> bool {
        self.endtime_unix > now_unix.saturating_add(TICKET_EXPIRY_MARGIN_SECS)
    }
}

struct ParsedCcache {
    default_principal: CcachePrincipal,
    credentials: Vec<CcacheCredential>,
}

fn parse_ccache(bytes: &[u8]) -> std::result::Result<ParsedCcache, String> {
    if bytes.len() > MAX_CCACHE_BYTES {
        return Err(format!("ccache exceeds {MAX_CCACHE_BYTES} bytes"));
    }
    if bytes.len() < 2 {
        return Err(String::from("ccache too short"));
    }
    let version = u16::from_be_bytes([bytes[0], bytes[1]]);
    if version != 0x0504 && version != 0x0503 {
        return Err(format!("unsupported ccache version 0x{version:04x}"));
    }

    let mut pos = 2usize;
    if version == 0x0504 {
        let header_len = usize::from(read_be_u16(bytes, &mut pos)?);
        let _ = read_slice(bytes, &mut pos, header_len)?;
    }

    let default_principal = read_ccache_principal(bytes, &mut pos)?;
    let mut credentials = Vec::new();

    while pos < bytes.len() {
        let client = read_ccache_principal(bytes, &mut pos)?;
        let server = read_ccache_principal(bytes, &mut pos)?;

        let keytype = i32::from(read_be_u16(bytes, &mut pos)?);
        if version == 0x0503 {
            let _etype_dup = read_be_u16(bytes, &mut pos)?;
        }
        let key_bytes = read_u32_bytes(bytes, &mut pos)?;

        let _authtime = read_be_u32(bytes, &mut pos)?;
        let _starttime = read_be_u32(bytes, &mut pos)?;
        let endtime = u64::from(read_be_u32(bytes, &mut pos)?);
        let _renew_till = read_be_u32(bytes, &mut pos)?;

        let _is_skey = read_u8(bytes, &mut pos)?;
        let _ticket_flags = read_be_u32(bytes, &mut pos)?;

        let num_addrs = read_be_u32(bytes, &mut pos)? as usize;
        if num_addrs > 1024 {
            return Err(format!("ccache address count {num_addrs} too large"));
        }
        for _ in 0..num_addrs {
            let _addr_type = read_be_u16(bytes, &mut pos)?;
            let _ = read_u32_bytes(bytes, &mut pos)?;
        }

        let num_authdata = read_be_u32(bytes, &mut pos)? as usize;
        if num_authdata > 1024 {
            return Err(format!("ccache authdata count {num_authdata} too large"));
        }
        for _ in 0..num_authdata {
            let _ad_type = read_be_u16(bytes, &mut pos)?;
            let _ = read_u32_bytes(bytes, &mut pos)?;
        }

        let ticket_der = read_u32_bytes(bytes, &mut pos)?;
        let _second_ticket = read_u32_bytes(bytes, &mut pos)?;

        // Skip MIT ccache config pseudo-entries.
        if server.realm == "X-CACHECONF:"
            || server
                .components
                .first()
                .is_some_and(|s| s == "krb5_ccache_conf_data")
        {
            continue;
        }
        let Ok(session_key) = KerberosKey::from_i32(keytype, key_bytes.to_vec()) else {
            continue;
        };
        let Ok(ticket) = Ticket::decode(ticket_der) else {
            continue;
        };

        credentials.push(CcacheCredential {
            crealm: client.realm,
            cname: PrincipalName {
                name_type: client.name_type,
                name_string: client.components,
            },
            server_realm: server.realm,
            server_components: server.components,
            session_key,
            endtime_unix: endtime,
            ticket,
        });
    }

    Ok(ParsedCcache {
        default_principal,
        credentials,
    })
}

fn read_ccache_principal(
    bytes: &[u8],
    pos: &mut usize,
) -> std::result::Result<CcachePrincipal, String> {
    let name_type = read_be_u32(bytes, pos)? as i32;
    let num_components = read_be_u32(bytes, pos)? as usize;
    if num_components > MAX_PRINCIPAL_COMPONENTS {
        return Err(format!("ccache principal components {num_components} too large"));
    }
    let realm_bytes = read_u32_bytes(bytes, pos)?;
    let realm = String::from_utf8(realm_bytes.to_vec())
        .map_err(|_| String::from("non-UTF8 realm in ccache"))?;
    let mut components = Vec::with_capacity(num_components);
    for _ in 0..num_components {
        let comp_bytes = read_u32_bytes(bytes, pos)?;
        components.push(
            String::from_utf8(comp_bytes.to_vec())
                .map_err(|_| String::from("non-UTF8 principal component in ccache"))?,
        );
    }
    Ok(CcachePrincipal {
        name_type,
        realm,
        components,
    })
}

// ── Small Pure Helpers ───────────────────────────────────────────────────────

fn read_u8(bytes: &[u8], pos: &mut usize) -> std::result::Result<u8, String> {
    let b = *bytes
        .get(*pos)
        .ok_or_else(|| String::from("unexpected EOF"))?;
    *pos += 1;
    Ok(b)
}

fn read_be_u16(bytes: &[u8], pos: &mut usize) -> std::result::Result<u16, String> {
    let s = read_slice(bytes, pos, 2)?;
    Ok(u16::from_be_bytes([s[0], s[1]]))
}

fn read_be_u32(bytes: &[u8], pos: &mut usize) -> std::result::Result<u32, String> {
    let s = read_slice(bytes, pos, 4)?;
    Ok(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
}

fn read_slice<'a>(
    bytes: &'a [u8],
    pos: &mut usize,
    len: usize,
) -> std::result::Result<&'a [u8], String> {
    let end = pos
        .checked_add(len)
        .filter(|&e| e <= bytes.len())
        .ok_or_else(|| String::from("unexpected EOF"))?;
    let slice = &bytes[*pos..end];
    *pos = end;
    Ok(slice)
}

fn read_u16_utf8(bytes: &[u8], pos: &mut usize) -> std::result::Result<String, String> {
    let len = usize::from(read_be_u16(bytes, pos)?);
    let s = read_slice(bytes, pos, len)?;
    String::from_utf8(s.to_vec()).map_err(|_| String::from("non-UTF8 keytab string"))
}

fn read_u32_bytes<'a>(
    bytes: &'a [u8],
    pos: &mut usize,
) -> std::result::Result<&'a [u8], String> {
    let len = read_be_u32(bytes, pos)? as usize;
    read_slice(bytes, pos, len)
}

fn read_bounded_file(path: &PathBuf, max_bytes: usize, label: &str) -> Result<Vec<u8>> {
    let meta = std::fs::metadata(path).map_err(|e| {
        Error::Sasl(format!("stat {label} `{}` failed: {e}", path.display()))
    })?;
    if meta.len() > max_bytes as u64 {
        return Err(Error::Sasl(format!(
            "{label} `{}` exceeds {max_bytes} bytes",
            path.display()
        )));
    }
    std::fs::read(path)
        .map_err(|e| Error::Sasl(format!("read {label} `{}` failed: {e}", path.display())))
}

fn load_ccache_bytes(source: &GssapiCredentialsSource) -> Result<Option<Vec<u8>>> {
    match source {
        GssapiCredentialsSource::Ccache(Some(path)) => {
            Ok(Some(read_bounded_file(path, MAX_CCACHE_BYTES, "Kerberos ccache")?))
        }
        GssapiCredentialsSource::Ccache(None) => {
            let path = default_ccache_path()?;
            Ok(Some(read_bounded_file(&path, MAX_CCACHE_BYTES, "Kerberos ccache")?))
        }
        GssapiCredentialsSource::CcacheBytes(bytes) => Ok(Some(bytes.clone())),
        GssapiCredentialsSource::Keytab(_)
        | GssapiCredentialsSource::KeytabBytes(_)
        | GssapiCredentialsSource::Password(_) => Ok(None),
    }
}

fn default_ccache_path() -> Result<PathBuf> {
    if let Ok(val) = env::var("KRB5CCNAME") {
        if !val.is_empty() {
            if let Some(rest) = val.strip_prefix("FILE:") {
                return Ok(PathBuf::from(rest));
            }
            if !val.contains(':') {
                return Ok(PathBuf::from(val));
            }
            return Err(Error::Sasl(format!(
                "unsupported KRB5CCNAME scheme `{val}` (only FILE: paths are supported)"
            )));
        }
    }
    if let Ok(uid) = env::var("UID") {
        if !uid.is_empty() {
            return Ok(PathBuf::from(format!("/tmp/krb5cc_{uid}")));
        }
    }
    Err(Error::Sasl(String::from(
        "KRB5CCNAME is not set and no explicit ccache path was provided",
    )))
}

fn load_krb5_conf(explicit: Option<&PathBuf>) -> Option<Krb5Config> {
    if let Some(p) = explicit {
        return Krb5Config::from_path(p).ok();
    }
    if let Ok(p) = env::var("KRB5_CONFIG") {
        if !p.is_empty() {
            if let Ok(cfg) = Krb5Config::from_path(p) {
                return Some(cfg);
            }
        }
    }
    Krb5Config::from_path("/etc/krb5.conf").ok()
}

fn resolve_hint_realm(
    config: &GssapiConfig,
    krb5_conf: Option<&Krb5Config>,
    broker_host: &str,
) -> Option<String> {
    if let Some(ref r) = config.realm {
        return Some(r.clone());
    }
    if let Some(r) = krb5_conf.and_then(|c| c.realm_for_host(broker_host)) {
        return Some(r.to_owned());
    }
    if let Some(ref p) = config.principal {
        if let Some((_, r)) = p.rsplit_once('@') {
            return Some(r.to_owned());
        }
    }
    krb5_conf
        .and_then(Krb5Config::default_realm)
        .map(ToOwned::to_owned)
}

fn resolve_kdc_addrs(
    config: &GssapiConfig,
    krb5_conf: Option<&Krb5Config>,
    realm: &str,
) -> Result<Vec<String>> {
    if !config.kdc_addrs.is_empty() {
        return Ok(config.kdc_addrs.clone());
    }
    if let Some(conf) = krb5_conf {
        let kdcs: Vec<String> = conf
            .kdcs_for(realm)
            .iter()
            .map(|s| normalize_kdc_addr(s))
            .collect();
        if !kdcs.is_empty() {
            return Ok(kdcs);
        }
    }
    Err(Error::Sasl(format!(
        "no KDC configured for Kerberos realm `{realm}` (set GssapiConfig::with_kdc or krb5.conf)"
    )))
}

fn normalize_kdc_addr(raw: &str) -> String {
    let trimmed = raw
        .trim()
        .strip_prefix("tcp/")
        .unwrap_or(raw.trim());
    if let Some(rest) = trimmed.strip_prefix('[') {
        if rest.contains("]:") {
            return trimmed.to_owned();
        }
        return format!("{trimmed}:88");
    }
    if trimmed.rsplit_once(':').is_some_and(|(_, p)| p.parse::<u16>().is_ok()) {
        trimmed.to_owned()
    } else {
        format!("{trimmed}:88")
    }
}

fn extract_host(addr: &str) -> &str {
    let trimmed = addr.trim();
    if let Some(rest) = trimmed.strip_prefix('[') {
        return rest.split(']').next().unwrap_or("");
    }
    if let Some((host, port)) = trimmed.rsplit_once(':') {
        if port.parse::<u16>().is_ok() {
            return host;
        }
    }
    trimmed
}

fn parse_principal_str(
    principal: &str,
    default_realm: Option<&str>,
) -> std::result::Result<(Vec<String>, String), String> {
    let (name_part, realm) = match principal.rsplit_once('@') {
        Some((n, r)) => (n, r.to_owned()),
        None => {
            let r = default_realm.ok_or_else(|| {
                format!("Kerberos principal `{principal}` has no `@REALM` and no default realm is configured")
            })?;
            (principal, r.to_owned())
        }
    };
    if name_part.is_empty() || realm.is_empty() {
        return Err(format!("invalid Kerberos principal `{principal}`"));
    }
    let components: Vec<String> = name_part.split('/').map(ToOwned::to_owned).collect();
    if components.iter().any(String::is_empty) {
        return Err(format!("empty component in Kerberos principal `{principal}`"));
    }
    Ok((components, realm))
}

fn decode_method_data(e_data: &[u8]) -> std::result::Result<Vec<PaData>, String> {
    let mut outer = Der::new(e_data);
    let (tag, body) = outer
        .read_tlv()
        .map_err(|e| format!("KRB-ERROR e-data DER decode failed: {e:?}"))?;
    if tag != TAG_SEQUENCE {
        return Ok(Vec::new());
    }
    let mut seq = Der::new(body);
    let mut out = Vec::new();
    while !seq.is_empty() {
        let (_, elem_body) = seq
            .read_tlv()
            .map_err(|e| format!("METHOD-DATA entry decode failed: {e:?}"))?;
        // Reconstruct TLV for PaData::decode or parse fields directly.
        let mut p = Der::new(elem_body);
        let padata_type = {
            let inner = p
                .expect(0xA1)
                .map_err(|e| format!("PA-DATA padata-type missing: {e:?}"))?;
            let mut ir = Der::new(inner);
            i32::try_from(
                ir.read_integer()
                    .map_err(|e| format!("PA-DATA type int: {e:?}"))?,
            )
            .map_err(|_| String::from("PA-DATA type overflow"))?
        };
        let padata_value = {
            let inner = p
                .expect(0xA2)
                .map_err(|e| format!("PA-DATA padata-value missing: {e:?}"))?;
            let mut ir = Der::new(inner);
            ir.read_octet_string()
                .map_err(|e| format!("PA-DATA value octet string: {e:?}"))?
                .to_vec()
        };
        out.push(PaData {
            padata_type,
            padata_value,
        });
    }
    Ok(out)
}

fn extract_etype_info2_list(padata: &[PaData]) -> Vec<kerbcore::client::EtypeInfo2Entry> {
    for pa in padata {
        if pa.padata_type == PA_ETYPE_INFO2 {
            if let Ok(entries) = parse_etype_info2(&pa.padata_value) {
                return entries;
            }
        }
    }
    Vec::new()
}

fn derive_password_key(
    password: &str,
    realm: &str,
    components: &[String],
    etype: i32,
    padata: &[PaData],
) -> Result<KerberosKey> {
    let enctype = Enctype::from_i32(etype)
        .ok_or_else(|| Error::Sasl(format!("unsupported Kerberos enctype {etype}")))?;
    let info2 = extract_etype_info2_list(padata);
    let matched = info2.iter().find(|e| e.etype == etype);
    let salt = matched
        .and_then(|e| e.salt.clone())
        .unwrap_or_else(|| format!("{realm}{}", components.join("")));
    let default_iters = match enctype {
        Enctype::Aes128CtsHmacSha256_128 | Enctype::Aes256CtsHmacSha384_192 => 32_768,
        _ => 4096,
    };
    let iterations = matched
        .and_then(kerbcore::client::EtypeInfo2Entry::s2k_iterations)
        .unwrap_or(default_iters);
    if iterations > MAX_S2K_ITERATIONS {
        return Err(Error::Sasl(format!(
            "KDC requested excessive PBKDF2 s2k iterations ({iterations} > {MAX_S2K_ITERATIONS})"
        )));
    }
    Ok(KerberosKey::string_to_key(
        enctype,
        password,
        salt.as_bytes(),
        iterations,
    ))
}

fn random_nonce() -> Result<u32> {
    let mut b = [0u8; 4];
    getrandom::fill(&mut b)
        .map_err(|e| Error::Sasl(format!("OS CSPRNG failed for Kerberos nonce: {e}")))?;
    Ok(u32::from_be_bytes(b) & 0x7FFF_FFFF)
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn current_kerberos_time() -> (String, i32) {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO);
    (unix_to_kerberos_time(dur.as_secs()), dur.subsec_micros() as i32)
}

/// Parses GeneralizedTime `YYYYMMDDHHMMSSZ` into Unix seconds.
fn parse_kerberos_time(s: &str) -> Option<u64> {
    if s.len() < 15 || !s.ends_with('Z') {
        return None;
    }
    let year: i64 = s.get(0..4)?.parse().ok()?;
    let month: u32 = s.get(4..6)?.parse().ok()?;
    let day: u32 = s.get(6..8)?.parse().ok()?;
    let hour: u32 = s.get(8..10)?.parse().ok()?;
    let min: u32 = s.get(10..12)?.parse().ok()?;
    let sec: u32 = s.get(12..14)?.parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || min > 59 || sec > 60 {
        return None;
    }
    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let d = u64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + (doe as i64) - 719_468;
    let total = days
        .checked_mul(86_400)?
        .checked_add(i64::from(hour) * 3600 + i64::from(min) * 60 + i64::from(sec.min(59)))?;
    u64::try_from(total).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_test_keytab(realm: &str, comps: &[&str], kvno: u32, etype: u16, key: &[u8]) -> Vec<u8> {
        let mut entry = Vec::new();
        entry.extend_from_slice(&(comps.len() as u16).to_be_bytes());
        entry.extend_from_slice(&(realm.len() as u16).to_be_bytes());
        entry.extend_from_slice(realm.as_bytes());
        for c in comps {
            entry.extend_from_slice(&(c.len() as u16).to_be_bytes());
            entry.extend_from_slice(c.as_bytes());
        }
        entry.extend_from_slice(&1u32.to_be_bytes());
        entry.extend_from_slice(&1_700_000_000u32.to_be_bytes());
        entry.push((kvno & 0xFF) as u8);
        entry.extend_from_slice(&etype.to_be_bytes());
        entry.extend_from_slice(&(key.len() as u16).to_be_bytes());
        entry.extend_from_slice(key);
        entry.extend_from_slice(&kvno.to_be_bytes());

        let mut out = vec![0x05, 0x02];
        out.extend_from_slice(&(entry.len() as i32).to_be_bytes());
        out.extend_from_slice(&entry);
        out
    }

    #[test]
    fn keytab_parser_handles_entries_holes_and_enctype_selection() {
        let mut kt = build_test_keytab("EXAMPLE.COM", &["alice"], 1, 17, &[0x11u8; 16]);
        // Append a 5-byte deleted hole (-5) followed by kvno=2 AES256 entry.
        kt.extend_from_slice(&(-5i32).to_be_bytes());
        kt.extend_from_slice(&[0u8; 5]);
        let kt2 = build_test_keytab("EXAMPLE.COM", &["alice"], 2, 18, &[0x22u8; 32]);
        kt.extend_from_slice(&kt2[2..]);

        let entries = parse_keytab(&kt).expect("parse keytab");
        assert_eq!(entries.len(), 2);
        let key = select_keytab_key(&entries, "EXAMPLE.COM", &[String::from("alice")], None)
            .expect("select best key");
        assert_eq!(key.enctype(), Enctype::Aes256CtsHmacSha1_96);
        assert_eq!(key.key(), &[0x22u8; 32]);
    }

    #[test]
    fn rfc4121_wrap_integrity_zeros_ec_and_rrc_in_checksum_and_round_trips() {
        let key = KerberosKey::new(Enctype::Aes256CtsHmacSha1_96, vec![0x42u8; 32]).unwrap();
        let payload = [0x01u8, 0x00, 0x00, 0x00];
        let tok = rfc4121_wrap_integrity(&key, 99, &payload, true, true);
        assert_eq!(&tok[0..2], &TOK_ID_WRAP);
        // EC must equal checksum length (12 for AES256-SHA1).
        assert_eq!(u16::from_be_bytes([tok[4], tok[5]]), 12);
        assert_eq!(u16::from_be_bytes([tok[6], tok[7]]), 0);

        let unwrapped = rfc4121_unwrap(&key, &tok, true).expect("unwrap acceptor token");
        assert_eq!(unwrapped, payload);

        // Wrong direction must be rejected.
        assert!(rfc4121_unwrap(&key, &tok, false).is_err());

        // Tampered payload byte must fail MIC check.
        let mut tampered = tok.clone();
        tampered[16] ^= 0x01;
        assert!(rfc4121_unwrap(&key, &tampered, true).is_err());

        // Non-zero RRC rotation must unwrap cleanly.
        let mut rotated = tok[..16].to_vec();
        rotated[6..8].copy_from_slice(&5u16.to_be_bytes());
        let body = &tok[16..];
        let r = 5 % body.len();
        rotated.extend_from_slice(&body[body.len() - r..]);
        rotated.extend_from_slice(&body[..body.len() - r]);
        assert_eq!(rfc4121_unwrap(&key, &rotated, true).unwrap(), payload);
    }

    #[test]
    fn gssapi_debug_redacts_secrets_and_fuzz_parsers_never_panic() {
        let cfg = GssapiConfig::password("alice@EXAMPLE.COM", "super-secret-krb-pw");
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("super-secret-krb-pw"));
        assert!(dbg.contains("redacted"));

        // Deterministic PRNG fuzzing of keytab and ccache parsers (10,000 hostile inputs).
        let mut state: u64 = 0xDEAD_BEEF_CAFE_BABE;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for i in 0..10_000usize {
            let len = (next() as usize) % 256;
            let mut buf = vec![0u8; len];
            for b in &mut buf {
                *b = (next() & 0xFF) as u8;
            }
            if len >= 2 && i % 3 == 0 {
                buf[0] = 0x05;
                buf[1] = if i % 2 == 0 { 0x02 } else { 0x04 };
            }
            let _ = parse_keytab(&buf);
            let _ = parse_ccache(&buf);
        }
    }
}
