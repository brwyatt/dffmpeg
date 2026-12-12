import os
from base64 import b64encode, urlsafe_b64encode

from cryptography.fernet import Fernet

from dffmpeg.common.crypto import BaseEncryption


class FernetEncryption(BaseEncryption):
    def __init__(self, key: str):
        super().__init__(key)
        # Configured keys are stored as standard base64 (see generate_key()), which BaseEncryption decodes to raw bytes.
        # Fernet requires URL-safe base64 ("-" and "_" instead of "+" and "/"). Older cryptography releases silently
        # accepted standard base64, but newer ones reject it, so re-encode as URL-safe. The underlying key bytes are
        # unchanged, so existing keys and stored ciphertext remain valid.
        self._fernet = Fernet(urlsafe_b64encode(self.key))

    def encrypt(self, data: str) -> str:
        return self._fernet.encrypt(data.encode()).decode("ascii")

    def decrypt(self, data: str) -> str:
        return self._fernet.decrypt(data.encode()).decode()

    @classmethod
    def generate_key(cls) -> str:
        return b64encode(os.urandom(32)).decode("ascii")
