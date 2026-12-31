//! Authenticated Avro Value protection for application-held keys.

use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicBool, Ordering},
};

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use chacha20poly1305::{
    aead::{Aead, KeyInit, Payload},
    XChaCha20Poly1305, XNonce,
};
use zeroize::Zeroizing;

use crate::{
    avro_decode, avro_encode, decode_avro_value_blob, encode_avro_value, AvroValue, PayloadEnvelope,
};

use crate::payload_protection::Boundary;

use crate::client_payload::PROTECTED_VALUE_V1_HEADER as HEADER;
const PLAIN_HEADER: [u8; 10] = [0xc3, 0x01, 0xe2, 0xa3, 0x3d, 0xff, 0x55, 0x80, 0x22, 0x37];
const VERSION: i64 = 1;
const ALGORITHM: &str = "xchacha20poly1305-ietf";
const NONCE_LEN: usize = 24;
const TAG_LEN: usize = 16;

/// Scope established by the application or protocol admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProtectionContext<'a> {
    namespace: &'a str,
    namespace_len: u32,
    boundary: Boundary,
}

impl<'a> ProtectionContext<'a> {
    pub fn new(namespace: &'a str, boundary: Boundary) -> Result<Self, ProtectionError> {
        let namespace_len =
            u32::try_from(namespace.len()).map_err(|_| ProtectionError::InvalidContext)?;
        if namespace_len == 0 {
            return Err(ProtectionError::InvalidContext);
        }
        Ok(Self {
            namespace,
            namespace_len,
            boundary,
        })
    }

    fn aad(self, key_id: &str) -> Vec<u8> {
        let mut aad = b"durable-workflow.payload-protection\0\x01".to_vec();
        for (len, text) in [
            (ALGORITHM.len() as u32, ALGORITHM),
            (key_id.len() as u32, key_id),
            (self.namespace_len, self.namespace),
            (
                self.boundary.wire_name().len() as u32,
                self.boundary.wire_name(),
            ),
        ] {
            aad.extend_from_slice(&len.to_be_bytes());
            aad.extend_from_slice(text.as_bytes());
        }
        aad
    }
}

/// Stable failures contain no application values, key IDs, or raw wire data.
#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProtectionError {
    #[error("payload_envelope_unsupported")]
    EnvelopeUnsupported,
    #[error("payload_key_unavailable")]
    KeyUnavailable,
    #[error("payload_authentication_failed")]
    AuthenticationFailed,
    #[error("payload_plaintext_invalid")]
    PlaintextInvalid,
    #[error("payload_protection_required")]
    ProtectionRequired,
    #[error("payload_protection_boundary_unsupported")]
    BoundaryUnsupported,
    #[error("payload_protection_invalid_prepared_command")]
    InvalidPreparedCommand,
    #[error("payload_protection_invalid_context")]
    InvalidContext,
    #[error("payload_protection_invalid_key_configuration")]
    InvalidKeyConfiguration,
    #[error("payload_protection_unavailable")]
    Unavailable,
    /// Something that the workflow or the worker uses can't be protected.
    #[error("{0}")]
    NotCovered(&'static str),
}

/// A process-local keyring. A missing active key makes this configuration read-only.
pub struct PayloadProtection {
    keys: BTreeMap<String, XChaCha20Poly1305>,
    active_key_id: Option<String>,
    allow_plaintext: bool,
    /// Whether the log says that the reason of a scope's cancellation was left out.
    reason_reported: AtomicBool,
    details_reported: AtomicBool,
    heartbeat_reported: AtomicBool,
}

impl std::fmt::Debug for PayloadProtection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PayloadProtection")
            .finish_non_exhaustive()
    }
}

impl PayloadProtection {
    pub fn new(
        keys: impl IntoIterator<Item = (String, [u8; 32])>,
        active_key_id: Option<String>,
    ) -> Result<Self, ProtectionError> {
        let mut ciphers = BTreeMap::new();
        for (id, key) in keys {
            let key = Zeroizing::new(key);
            if !valid_key_id(&id) || ciphers.contains_key(&id) {
                return Err(ProtectionError::InvalidKeyConfiguration);
            }
            let cipher = XChaCha20Poly1305::new_from_slice(key.as_ref())
                .map_err(|_| ProtectionError::InvalidKeyConfiguration)?;
            ciphers.insert(id, cipher);
        }
        if active_key_id
            .as_ref()
            .is_some_and(|id| !ciphers.contains_key(id))
        {
            return Err(ProtectionError::KeyUnavailable);
        }
        Ok(Self {
            keys: ciphers,
            active_key_id,
            allow_plaintext: false,
            reason_reported: AtomicBool::new(false),
            details_reported: AtomicBool::new(false),
            heartbeat_reported: AtomicBool::new(false),
        })
    }

    /// The reason of a scope's cancellation would leave the worker in the clear,
    /// so it's left out, and the log says so once.
    pub(crate) fn report_left_out_reason(&self) {
        if !self.reason_reported.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                target: "durable_workflow::worker",
                "payload protection doesn't cover the reason of a cancellation scope's cancellation, so the worker leaves it out"
            );
        }
    }

    /// The details of a failure would leave the worker in the clear, so it
    /// reports the failure without them, and the log says so once.
    pub(crate) fn report_left_out_details(&self) {
        if !self.details_reported.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                target: "durable_workflow::worker",
                "reported a failure without its details, because payload protection doesn't cover them"
            );
        }
    }

    /// A heartbeat goes out without its details, and the log says so once.
    pub(crate) fn report_left_out_heartbeat_details(&self) {
        if !self.heartbeat_reported.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                target: "durable_workflow::worker",
                "sent a heartbeat without its details, because payload protection doesn't cover them"
            );
        }
    }

    /// Permit reads of historical plain Avro Value envelopes during migration.
    pub fn allow_plaintext_reads(mut self) -> Self {
        self.allow_plaintext = true;
        self
    }

    pub(crate) fn plaintext_reads_enabled(&self) -> bool {
        self.allow_plaintext
    }

    pub(crate) fn can_write(&self) -> bool {
        self.active_key_id.is_some()
    }

    /// Protect once at admission. Retain the returned envelope across retries.
    pub fn protect(
        &self,
        value: &AvroValue,
        context: ProtectionContext<'_>,
    ) -> Result<PayloadEnvelope, ProtectionError> {
        let key_id = self
            .active_key_id
            .as_deref()
            .ok_or(ProtectionError::KeyUnavailable)?;
        let mut nonce = [0; NONCE_LEN];
        getrandom::fill(&mut nonce).map_err(|_| ProtectionError::Unavailable)?;
        self.protect_with_nonce(value, context, key_id, nonce)
    }

    fn protect_with_nonce(
        &self,
        value: &AvroValue,
        context: ProtectionContext<'_>,
        key_id: &str,
        nonce: [u8; NONCE_LEN],
    ) -> Result<PayloadEnvelope, ProtectionError> {
        let cipher = self
            .keys
            .get(key_id)
            .ok_or(ProtectionError::KeyUnavailable)?;
        let blob = Zeroizing::new(
            encode_avro_value(value)
                .map_err(|_| ProtectionError::PlaintextInvalid)?
                .blob,
        );
        let plain = Zeroizing::new(
            BASE64
                .decode(blob.as_bytes())
                .map_err(|_| ProtectionError::PlaintextInvalid)?,
        );
        let ciphertext = cipher
            .encrypt(
                &XNonce::from(nonce),
                Payload {
                    msg: plain.as_slice(),
                    aad: &context.aad(key_id),
                },
            )
            .map_err(|_| ProtectionError::Unavailable)?;
        let wire = frame(key_id, &nonce, &ciphertext);
        Ok(PayloadEnvelope {
            codec: "avro".into(),
            blob: BASE64.encode(wire),
        })
    }

    pub fn open(
        &self,
        envelope: &PayloadEnvelope,
        context: ProtectionContext<'_>,
    ) -> Result<AvroValue, ProtectionError> {
        self.open_with_policy(envelope, context, self.allow_plaintext)
    }

    pub(crate) fn open_strict(
        &self,
        envelope: &PayloadEnvelope,
        context: ProtectionContext<'_>,
    ) -> Result<AvroValue, ProtectionError> {
        self.open_with_policy(envelope, context, false)
    }

    fn open_with_policy(
        &self,
        envelope: &PayloadEnvelope,
        context: ProtectionContext<'_>,
        allow_plaintext: bool,
    ) -> Result<AvroValue, ProtectionError> {
        if envelope.codec != "avro" {
            return Err(ProtectionError::EnvelopeUnsupported);
        }
        let wire = Zeroizing::new(
            BASE64
                .decode(envelope.blob.as_bytes())
                .map_err(|_| ProtectionError::EnvelopeUnsupported)?,
        );
        if wire.starts_with(&PLAIN_HEADER) {
            if !allow_plaintext {
                return Err(ProtectionError::ProtectionRequired);
            }
            return decode_avro_value_blob(&envelope.blob)
                .map_err(|_| ProtectionError::PlaintextInvalid);
        }
        let body = wire
            .strip_prefix(&HEADER)
            .ok_or(ProtectionError::EnvelopeUnsupported)?;
        let (VERSION, [alg, key_id, nonce, ciphertext]) =
            avro_decode::read_fields(body).map_err(|_| ProtectionError::EnvelopeUnsupported)?
        else {
            return Err(ProtectionError::EnvelopeUnsupported);
        };
        let nonce =
            <[u8; NONCE_LEN]>::try_from(nonce).map_err(|_| ProtectionError::EnvelopeUnsupported)?;
        let key_id =
            std::str::from_utf8(key_id).map_err(|_| ProtectionError::EnvelopeUnsupported)?;
        if alg != ALGORITHM.as_bytes() || !valid_key_id(key_id) || ciphertext.len() < TAG_LEN {
            return Err(ProtectionError::EnvelopeUnsupported);
        }
        let cipher = self
            .keys
            .get(key_id)
            .ok_or(ProtectionError::KeyUnavailable)?;
        let plain = Zeroizing::new(
            cipher
                .decrypt(
                    &XNonce::from(nonce),
                    Payload {
                        msg: ciphertext,
                        aad: &context.aad(key_id),
                    },
                )
                .map_err(|_| ProtectionError::AuthenticationFailed)?,
        );
        if !plain.starts_with(&PLAIN_HEADER) {
            return Err(ProtectionError::PlaintextInvalid);
        }
        let encoded = Zeroizing::new(BASE64.encode(plain.as_slice()));
        decode_avro_value_blob(&encoded).map_err(|_| ProtectionError::PlaintextInvalid)
    }
}

/// The record of `schema/protected-value-v1.avsc`, field after field.
fn frame(key_id: &str, nonce: &[u8], ciphertext: &[u8]) -> Vec<u8> {
    let mut frame = HEADER.to_vec();
    avro_encode::long(&mut frame, VERSION);
    for field in [ALGORITHM.as_bytes(), key_id.as_bytes(), nonce, ciphertext] {
        avro_encode::bytes(&mut frame, field);
    }
    frame
}

fn valid_key_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn unhex<const N: usize>(text: &str) -> [u8; N] {
        assert_eq!(text.len(), N * 2);
        std::array::from_fn(|index| {
            u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).unwrap()
        })
    }

    #[test]
    fn accepted_vector_has_exact_aad_wire_and_plaintext() {
        let vectors: Value =
            serde_json::from_str(include_str!("../schema/protected-value-v1-vectors.json"))
                .unwrap();
        let vector = &vectors["vectors"][0];
        let key_id = vector["key_id"].as_str().unwrap();
        let key = unhex(vector["key_hex"].as_str().unwrap());
        let nonce = unhex(vector["nonce_hex"].as_str().unwrap());
        let expected = AvroValue::from_serialize(&vector["value_json"]).unwrap();
        let scope = ProtectionContext::new(
            vector["namespace"].as_str().unwrap(),
            Boundary::WorkflowInput,
        )
        .unwrap();
        let aad = scope.aad(key_id);
        let expected_aad = vector["aad_hex"].as_str().unwrap();
        assert_eq!(aad.len() * 2, expected_aad.len());
        for (index, value) in aad.iter().enumerate() {
            assert_eq!(
                *value,
                u8::from_str_radix(&expected_aad[index * 2..index * 2 + 2], 16).unwrap()
            );
        }
        let protection =
            PayloadProtection::new([(key_id.to_string(), key)], Some(key_id.to_string())).unwrap();
        let encrypted = protection
            .protect_with_nonce(&expected, scope, key_id, nonce)
            .unwrap();
        assert_eq!(
            encrypted.blob,
            vector["outer_single_object_base64"].as_str().unwrap()
        );
        assert_eq!(protection.open(&encrypted, scope).unwrap(), expected);
        let wrong_boundary = ProtectionContext::new(
            vector["namespace"].as_str().unwrap(),
            Boundary::ActivityInput,
        )
        .unwrap();
        assert_eq!(
            protection.open(&encrypted, wrong_boundary),
            Err(ProtectionError::AuthenticationFailed)
        );
        let wrong_namespace = ProtectionContext::new("tenant-b", Boundary::WorkflowInput).unwrap();
        assert_eq!(
            protection.open(&encrypted, wrong_namespace),
            Err(ProtectionError::AuthenticationFailed)
        );
        let missing = PayloadProtection::new([], None).unwrap();
        assert_eq!(
            missing.open(&encrypted, scope),
            Err(ProtectionError::KeyUnavailable)
        );
    }

    #[test]
    fn frames_that_apache_avro_wrote_are_read_and_written_alike() {
        let recorded: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/protected-frames-apache-avro.json"
        ))
        .unwrap();
        let text = |value: &Value| value.as_str().unwrap().to_owned();
        let (key, nonce) = (
            unhex(&text(&recorded["key"])),
            unhex(&text(&recorded["nonce"])),
        );
        let namespace = text(&recorded["namespace"]);
        let scope = ProtectionContext::new(&namespace, Boundary::WorkflowInput).unwrap();
        for frame in recorded["frames"].as_array().unwrap() {
            let key_id = text(&frame["key_id"]);
            let protection =
                PayloadProtection::new([(key_id.clone(), key)], Some(key_id.clone())).unwrap();
            let value = decode_avro_value_blob(&text(&frame["plain"])).unwrap();
            let written = protection
                .protect_with_nonce(&value, scope, &key_id, nonce)
                .unwrap();
            assert_eq!(written.blob, text(&frame["blob"]));
            assert_eq!(protection.open(&written, scope).unwrap(), value);
        }
    }

    #[test]
    fn an_envelope_that_is_cut_off_or_too_long_is_refused() {
        let scope = ProtectionContext::new("orders", Boundary::SignalInput).unwrap();
        let protection =
            PayloadProtection::new([("key".into(), [7; 32])], Some("key".into())).unwrap();
        let whole = protection.protect(&AvroValue::Null, scope).unwrap();
        let whole = BASE64.decode(whole.blob).unwrap();
        let longer = [&whole[..], &[0]].concat();
        for wire in (0..whole.len())
            .map(|end| &whole[..end])
            .chain([&longer[..]])
        {
            let envelope = PayloadEnvelope {
                codec: "avro".into(),
                blob: BASE64.encode(wire),
            };
            assert_eq!(
                protection.open(&envelope, scope),
                Err(ProtectionError::EnvelopeUnsupported)
            );
        }
    }

    #[test]
    fn rotation_and_migration_reads_never_fall_back_from_a_protected_frame() {
        let scope = ProtectionContext::new("orders", Boundary::SignalInput).unwrap();
        let value = AvroValue::Array(vec![
            AvroValue::Long(i64::MAX),
            AvroValue::Null,
            AvroValue::String("λ".into()),
        ]);
        let original =
            PayloadProtection::new([("old".into(), [7; 32])], Some("old".into())).unwrap();
        let saved = original.protect(&value, scope).unwrap();
        let rotation = PayloadProtection::new(
            [("old".into(), [7; 32]), ("new".into(), [8; 32])],
            Some("new".into()),
        )
        .unwrap();
        assert_eq!(rotation.open(&saved, scope).unwrap(), value);
        let fresh = rotation.protect(&value, scope).unwrap();
        assert_ne!(fresh.blob, rotation.protect(&value, scope).unwrap().blob);

        let plain = encode_avro_value(&value).unwrap();
        assert_eq!(
            rotation.open(&plain, scope),
            Err(ProtectionError::ProtectionRequired)
        );
        let reader = PayloadProtection::new([("new".into(), [8; 32])], None)
            .unwrap()
            .allow_plaintext_reads();
        assert_eq!(reader.open(&plain, scope).unwrap(), value);
        assert_eq!(reader.open(&fresh, scope).unwrap(), value);
        assert_eq!(
            reader.open(&saved, scope),
            Err(ProtectionError::KeyUnavailable)
        );
        assert!(matches!(
            reader.protect(&value, scope),
            Err(ProtectionError::KeyUnavailable)
        ));
        let mut tampered = BASE64.decode(&fresh.blob).unwrap();
        *tampered.last_mut().unwrap() ^= 1;
        let tampered = PayloadEnvelope {
            codec: "avro".into(),
            blob: BASE64.encode(tampered),
        };
        assert_eq!(
            reader.open(&tampered, scope),
            Err(ProtectionError::AuthenticationFailed)
        );
    }
}
