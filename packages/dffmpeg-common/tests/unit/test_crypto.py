import os
from base64 import b64encode

import pytest

from dffmpeg.common.crypto import CryptoManager
from dffmpeg.common.crypto.fernet import FernetEncryption


def test_fernet_encryption():
    key = b64encode(os.urandom(32)).decode("ascii")
    fernet = FernetEncryption(key)

    original = "secret_hmac_key"
    encrypted = fernet.encrypt(original)
    assert encrypted != original

    decrypted = fernet.decrypt(encrypted)
    assert decrypted == original


# Keys are stored as *standard* base64 (what generate_key() emits). These raw values force "+" and "/" into the
# encoded form, which newer cryptography releases reject if passed to Fernet without URL-safe re-encoding.
SPECIAL_CHAR_KEYS = [
    b64encode(bytes([0xFB, 0xFF] * 16)).decode("ascii"),
    b64encode(bytes([0xFF] * 32)).decode("ascii"),
    b64encode(bytes([0xFB] * 32)).decode("ascii"),
]


@pytest.mark.parametrize("key", SPECIAL_CHAR_KEYS)
def test_fernet_encryption_standard_b64_special_chars(key):
    assert "+" in key or "/" in key

    fernet = FernetEncryption(key)
    encrypted = fernet.encrypt("secret_hmac_key")
    assert fernet.decrypt(encrypted) == "secret_hmac_key"


def test_fernet_decrypts_token_from_previous_implementation():
    # Known-answer vector: token created by the previous implementation (standard b64 re-encode) on
    # cryptography 50.0.0. Existing stored data must remain decryptable with the same configured key.
    key = "+//7//v/+//7//v/+//7//v/+//7//v/+//7//v/+/8="
    token = (
        "gAAAAABrHatmYw1XsoiW2G1E-QarRkBsz7g6SAQRhazxWcS4NwmkULQ6sbgIocEf"
        "Xxp29esRPVcP9gRlDQZXBHgvkgFzN2VDOOiZ0dBMXRx9kCmiJLPQqSQ="
    )

    assert FernetEncryption(key).decrypt(token) == "known-answer-plaintext"


def test_crypto_manager_pluggable(monkeypatch):
    # Mock entrypoint loading if necessary, but we can use real Fernet if registered
    # For a unit test, we'll just test the logic with real Fernet

    key_id = "1"
    raw_key = b64encode(os.urandom(32)).decode("ascii")
    keys = {key_id: f"fernet:{raw_key}"}

    manager = CryptoManager(keys)

    original = "my_hmac_key"
    encrypted = manager.encrypt(original, key_id)
    assert encrypted != original

    decrypted = manager.decrypt(encrypted, key_id)
    assert decrypted == original


def test_crypto_manager_missing_key():
    manager = CryptoManager({})
    with pytest.raises(ValueError, match="Unknown key ID: missing"):
        manager.encrypt("data", "missing")


def test_crypto_manager_invalid_format():
    manager = CryptoManager({"k1": "invalid_format"})
    with pytest.raises(ValueError, match="Invalid key format"):
        manager.encrypt("data", "k1")
