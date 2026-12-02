import argparse
import hashlib
import json
import os
from urllib.request import Request, urlopen

import boto3

parser = argparse.ArgumentParser(
    description="Create one customer-local user's hashed access key and Daytona configuration."
)
parser.add_argument("--email", required=True, help="User email returned by the Tracker identity endpoint.")
parser.add_argument("--organization", required=True, help="Single customer organization owned by this Tracker.")
parser.add_argument("--secret-name", required=True, help="New customer-owned Secrets Manager secret name.")
arguments = parser.parse_args()
token = os.environ["VALKYRIE_API_KEY"]
if len(token) < 32:
    raise ValueError("VALKYRIE_API_KEY must contain at least 32 random characters")
daytona_url = os.environ.get("DAYTONA_API_URL", "https://app.daytona.io/api")
request = Request(
    daytona_url.rstrip("/") + "/api-keys/current",
    headers={"Authorization": "Bearer " + os.environ["DAYTONA_API_KEY"]},
)
with urlopen(request, timeout=30) as response:
    permissions = json.load(response)["permissions"]
if not {"write:sandboxes", "delete:sandboxes"}.issubset(permissions):
    raise ValueError("The Daytona key requires write:sandboxes and delete:sandboxes permissions")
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
    "daytona": {
        "DAYTONA_API_KEY": os.environ["DAYTONA_API_KEY"],
        "DAYTONA_API_URL": daytona_url,
        "DAYTONA_TARGET": os.environ.get("DAYTONA_TARGET", "us"),
    },
}
client = boto3.Session(profile_name=os.environ.get("AWS_PROFILE")).client("secretsmanager")
response = client.create_secret(Name=arguments.secret_name, SecretString=json.dumps(configuration))
print(response["ARN"])
