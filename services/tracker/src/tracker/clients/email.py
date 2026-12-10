from __future__ import annotations

from functools import lru_cache
from typing import Any, cast

import boto3
from botocore.config import Config

_CONFIG = Config(connect_timeout=3, read_timeout=5, retries={"mode": "standard", "total_max_attempts": 2})


@lru_cache(maxsize=1)
def _ses_client() -> Any:
    client_factory = cast(Any, boto3.client)  # pyright: ignore[reportUnknownMemberType]
    return client_factory("sesv2", config=_CONFIG)


def send_email(
    *, sender: str, recipient: str, subject: str, text: str, html: str, jpeg_images: dict[str, bytes]
) -> None:
    _ses_client().send_email(
        FromEmailAddress=sender,
        Destination={"ToAddresses": [recipient]},
        Content={
            "Simple": {
                "Subject": {"Data": subject},
                "Body": {"Text": {"Data": text}, "Html": {"Data": html}},
                "Attachments": [
                    {
                        "FileName": f"{content_id}.jpg",
                        "ContentType": "image/jpeg",
                        "ContentDisposition": "INLINE",
                        "ContentTransferEncoding": "BASE64",
                        "ContentId": content_id,
                        "RawContent": image,
                    }
                    for content_id, image in jpeg_images.items()
                ],
            }
        },
    )
