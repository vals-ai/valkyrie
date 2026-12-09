import hashlib
from typing import Any, cast

import boto3
from botocore.config import Config
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey
from cryptography.hazmat.primitives.serialization import load_der_public_key

_KMS_CONFIG = Config(connect_timeout=2, read_timeout=5, retries={"mode": "standard", "total_max_attempts": 3})
_RS256 = "RSASSA_PKCS1_V1_5_SHA_256"


class KmsSigningKey:
    def __init__(self, key_id: str) -> None:
        self._key_id = key_id
        self._kms: Any = boto3.client("kms", config=_KMS_CONFIG)  # pyright: ignore[reportUnknownMemberType]

    def public_key(self) -> RSAPublicKey:
        return cast(RSAPublicKey, load_der_public_key(self._kms.get_public_key(KeyId=self._key_id)["PublicKey"]))

    def sign(self, message: bytes) -> bytes:
        return self._kms.sign(
            KeyId=self._key_id,
            Message=hashlib.sha256(message).digest(),
            MessageType="DIGEST",
            SigningAlgorithm=_RS256,
        )["Signature"]
