import argparse
import hashlib
import json
import os
from urllib.parse import urlsplit

import boto3

parser = argparse.ArgumentParser(description="Create customer-local access and Vals Sandbox configuration.")
parser.add_argument("--email", required=True, help="User email returned by the Tracker identity endpoint.")
parser.add_argument("--organization", required=True, help="Single customer organization owned by this Tracker.")
parser.add_argument("--secret-name", required=True, help="New customer-owned Secrets Manager secret name.")
arguments = parser.parse_args()
token = os.environ["VALKYRIE_API_KEY"]
if len(token) < 32:
    raise ValueError("VALKYRIE_API_KEY must contain at least 32 random characters")
sandbox_url = os.environ.get("VALS_SANDBOX_API_URL", "")
sandbox_key = os.environ.get("VALS_SANDBOX_API_KEY", "")
endpoint = urlsplit(sandbox_url)
if endpoint.scheme != "https" or not endpoint.hostname or endpoint.username is not None or not sandbox_key.strip():
    raise ValueError("Vals Sandbox requires an HTTPS API URL and an org API key")
configuration = {
    "auth": {
        "organization": arguments.organization,
        "keys": [
            {
                "id": arguments.email.lower(),
                "email": arguments.email.lower(),
                "sha256": hashlib.sha256(token.encode()).hexdigest(),
            }
        ],
    },
    "vals_sandbox": {
        "VALS_SANDBOX_API_URL": sandbox_url,
        "VALS_SANDBOX_API_KEY": sandbox_key,
    },
}
client = boto3.Session(profile_name=os.environ.get("AWS_PROFILE")).client("secretsmanager")
response = client.create_secret(Name=arguments.secret_name, SecretString=json.dumps(configuration))
print(response["ARN"])
