"""Create an RSA key pair for the Snowflake service user and the JSON for AWS Secrets Manager.

Key-pair auth is how pipelines log in to Snowflake: Snowflake is phasing out password-only
logins, and TYPE=SERVICE users cannot use passwords at all.

    pip install cryptography
    python scripts/make_snowflake_keypair.py --account-url ABCDEFG-XY12345.snowflakecomputing.com

Writes (all under secrets/, which .gitignore keeps out of Git):
    secrets/snowflake_rsa_key.p8      private key (unencrypted PKCS#8). Keep it private.
    secrets/snowflake_rsa_key.pub     public key
    secrets/snowflake_secret.json     {"url", "user", "pem_private_key"} for Secrets Manager
and prints the ALTER USER statement to run in Snowflake.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa


def pem_body(pem: str) -> str:
    return "".join(line for line in pem.splitlines() if line and not line.startswith("-----"))


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--account-url", required=True,
                   help="e.g. ABCDEFG-XY12345.snowflakecomputing.com (no https://)")
    p.add_argument("--user", default="SVC_SHOPSTREAM")
    p.add_argument("--out", default="secrets")
    args = p.parse_args()

    url = args.account_url.replace("https://", "").replace("http://", "").strip("/ ")
    out = Path(args.out)
    out.mkdir(exist_ok=True)

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ).decode()
    public_pem = key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    ).decode()

    (out / "snowflake_rsa_key.p8").write_text(private_pem, encoding="ascii")
    (out / "snowflake_rsa_key.pub").write_text(public_pem, encoding="ascii")
    secret = {"url": url, "user": args.user, "pem_private_key": pem_body(private_pem)}
    (out / "snowflake_secret.json").write_text(json.dumps(secret), encoding="ascii")

    print(f"Wrote {out / 'snowflake_rsa_key.p8'}, {out / 'snowflake_rsa_key.pub'}, {out / 'snowflake_secret.json'}")
    print("\nRun this in a Snowflake worksheet (as ACCOUNTADMIN):\n")
    print(f"ALTER USER {args.user} SET RSA_PUBLIC_KEY='{pem_body(public_pem)}';")


if __name__ == "__main__":
    main()
