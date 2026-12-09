import argparse
import datetime
import hmac
import ipaddress
import json
import os
import secrets
import tempfile
import time
from collections.abc import Callable, Mapping
from pathlib import Path

import jwt
from jwt.algorithms import RSAAlgorithm
import uvicorn
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field

KEY_ID = "proof-1"
_DEFAULT_SUBJECT = "oidc-proof"


class IssuerSettings(BaseModel):
    model_config = ConfigDict(frozen=True)

    issuer: str = Field(pattern=r"^https://")
    audience: str = Field(min_length=1)
    subject: str = Field(default=_DEFAULT_SUBJECT, min_length=1)
    email: str = Field(min_length=3)
    scope: str = Field(default="valkyrie", min_length=1)
    client_secret: str = Field(repr=False, min_length=32)
    signing_key: str = Field(repr=False, min_length=1)
    token_ttl_seconds: int = Field(default=900, gt=0, le=3600)

    @classmethod
    def from_environment(cls, environ: Mapping[str, str]) -> "IssuerSettings":
        return cls(
            issuer=environ["OIDC_ISSUER"],
            audience=environ["OIDC_AUDIENCE"],
            subject=environ.get("OIDC_SUBJECT", _DEFAULT_SUBJECT),
            email=environ["OIDC_EMAIL"],
            scope=environ.get("OIDC_SCOPE", "valkyrie"),
            client_secret=environ["OIDC_CLIENT_SECRET"],
            signing_key=environ["OIDC_SIGNING_KEY"],
            token_ttl_seconds=int(environ.get("OIDC_TOKEN_TTL_SECONDS", "900")),
        )


def create_issuer_app(settings: IssuerSettings, clock: Callable[[], float] = time.time) -> FastAPI:
    key = serialization.load_pem_private_key(settings.signing_key.encode(), password=None)
    if not isinstance(key, rsa.RSAPrivateKey):
        raise ValueError("OIDC_SIGNING_KEY must be an RSA private key")
    public = json.loads(RSAAlgorithm.to_jwk(key.public_key()))
    jwks: dict[str, object] = {"keys": [{**public, "kid": KEY_ID, "use": "sig", "alg": "RS256"}]}
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    async def discovery() -> dict[str, object]:
        return {
            "issuer": settings.issuer,
            "jwks_uri": f"{settings.issuer}/.well-known/jwks.json",
            "token_endpoint": f"{settings.issuer}/token",
            "id_token_signing_alg_values_supported": ["RS256"],
            "subject_types_supported": ["public"],
            "response_types_supported": ["id_token"],
        }

    async def keys() -> dict[str, object]:
        return jwks

    async def token(request: Request) -> Response:
        authorization = request.headers.get("Authorization", "")
        if not hmac.compare_digest(authorization, f"Bearer {settings.client_secret}"):
            return JSONResponse(status_code=401, content={"error": "invalid_client"})
        issued = int(clock())
        claims = {
            "iss": settings.issuer,
            "aud": settings.audience,
            "sub": settings.subject,
            "iat": issued,
            "nbf": issued,
            "exp": issued + settings.token_ttl_seconds,
            "jti": secrets.token_hex(16),
            "scope": settings.scope,
            "ext": {"email": settings.email, "email_verified": True},
        }
        encoded = jwt.encode(claims, key, algorithm="RS256", headers={"kid": KEY_ID})
        return JSONResponse(
            {
                "access_token": encoded,
                "id_token": encoded,
                "token_type": "Bearer",
                "expires_in": settings.token_ttl_seconds,
            }
        )

    async def live() -> dict[str, str]:
        return {"status": "ok"}

    app.add_api_route(
        "/.well-known/openid-configuration",
        discovery,
        methods=["GET"],
        description="Return the OIDC discovery document of the proof issuer.",
    )
    app.add_api_route(
        "/.well-known/jwks.json", keys, methods=["GET"], description="Return the public RS256 signing key as a JWKS."
    )
    app.add_api_route(
        "/token",
        token,
        methods=["POST"],
        description="Issue a short-lived RS256 token for the proof subject. Returns 401 without the client secret.",
    )
    app.add_api_route("/health/live", live, methods=["GET"], description="Return `ok` while the issuer serves.")
    return app


def _pem(key: rsa.RSAPrivateKey) -> str:
    return key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ).decode()


def generate(addresses: list[str], days: int = 7) -> dict[str, str]:
    start = datetime.datetime.now(datetime.UTC) - datetime.timedelta(minutes=5)
    end = start + datetime.timedelta(days=days)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Valkyrie OIDC proof CA")])
    ca = (
        x509.CertificateBuilder()
        .subject_name(ca_name)
        .issuer_name(ca_name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(start)
        .not_valid_after(end)
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(x509.KeyUsage(False, False, False, False, False, True, True, False, False), critical=True)
        .sign(ca_key, hashes.SHA256())
    )
    tls_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    tls = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, addresses[0])]))
        .issuer_name(ca_name)
        .public_key(tls_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(start)
        .not_valid_after(end)
        .add_extension(
            x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address(address)) for address in addresses]),
            critical=False,
        )
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .sign(ca_key, hashes.SHA256())
    )
    return {
        "signing_key": _pem(rsa.generate_private_key(public_exponent=65537, key_size=2048)),
        "tls_key": _pem(tls_key),
        "tls_cert": tls.public_bytes(serialization.Encoding.PEM).decode(),
        "ca_cert": ca.public_bytes(serialization.Encoding.PEM).decode(),
        "client_secret": secrets.token_urlsafe(32),
    }


def serve() -> None:
    settings = IssuerSettings.from_environment(os.environ)
    directory = Path(tempfile.mkdtemp())
    certificate = directory / "tls.pem"
    private = directory / "tls.key"
    certificate.write_text(os.environ["OIDC_TLS_CERT"])
    private.write_text(os.environ["OIDC_TLS_KEY"])
    private.chmod(0o600)
    uvicorn.run(
        create_issuer_app(settings),
        host="0.0.0.0",
        port=int(os.environ.get("OIDC_PORT", "8443")),
        ssl_certfile=str(certificate),
        ssl_keyfile=str(private),
        access_log=False,
    )


def main() -> None:
    parser = argparse.ArgumentParser(prog="oidc_issuer.py")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve", help="Serve the proof issuer over HTTPS.")
    generator = commands.add_parser("generate", help="Write a secret JSON and the CA certificate.")
    generator.add_argument("--addresses", required=True, help="Comma-separated issuer IP addresses.")
    generator.add_argument("--secret-file", required=True, help="Path for the secret JSON.")
    generator.add_argument("--ca-file", required=True, help="Path for the CA certificate PEM.")
    arguments = parser.parse_args()
    if arguments.command == "serve":
        serve()
        return
    material = generate(arguments.addresses.split(","))
    secret = Path(arguments.secret_file)
    secret.write_text(json.dumps({name: value for name, value in material.items() if name != "ca_cert"}))
    secret.chmod(0o600)
    Path(arguments.ca_file).write_text(material["ca_cert"])


if __name__ == "__main__":
    main()
