import hashlib
import logging
from datetime import datetime, timezone
from typing import Optional

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from app.models import BucketConfig, S3Object

logger = logging.getLogger(__name__)

_RETRY_CONFIG = Config(retries={"max_attempts": 3, "mode": "adaptive"})


class S3Client:
    def __init__(self, bucket_cfg: BucketConfig):
        self._bucket = bucket_cfg.name
        session = boto3.Session(profile_name=bucket_cfg.profile) if bucket_cfg.profile else boto3.Session()
        self._client = session.client(
            "s3",
            region_name=bucket_cfg.region,
            endpoint_url=bucket_cfg.endpoint_url,
            config=_RETRY_CONFIG,
        )

    def list_objects(self, prefix: str = "") -> list[S3Object]:
        objects = []
        paginator = self._client.get_paginator("list_objects_v2")
        pages = paginator.paginate(Bucket=self._bucket, Prefix=prefix)

        for page in pages:
            for item in page.get("Contents", []):
                last_modified = item["LastModified"]
                if last_modified.tzinfo is None:
                    last_modified = last_modified.replace(tzinfo=timezone.utc)
                objects.append(
                    S3Object(
                        key=item["Key"],
                        size=item["Size"],
                        last_modified=last_modified,
                        etag=item["ETag"].strip('"'),
                        bucket=self._bucket,
                        version_id=item.get("VersionId"),
                    )
                )

        logger.debug("Listed %d objects in s3://%s/%s", len(objects), self._bucket, prefix)
        return objects

    def copy_object(self, source_key: str, target_client: "S3Client", target_key: str) -> None:
        # Server-side CopyObject only works within the same endpoint.
        # For cross-endpoint (different MinIO instances), stream download → upload.
        response = self._client.get_object(Bucket=self._bucket, Key=source_key)
        target_client._client.upload_fileobj(
            response["Body"],
            target_client._bucket,
            target_key,
        )
        logger.info("Copied s3://%s/%s → s3://%s/%s", self._bucket, source_key, target_client._bucket, target_key)

    def delete_object(self, key: str) -> None:
        self._client.delete_object(Bucket=self._bucket, Key=key)
        logger.info("Deleted s3://%s/%s", self._bucket, key)

    def calculate_sha256(self, key: str, max_size_bytes: int) -> Optional[str]:
        try:
            head = self._client.head_object(Bucket=self._bucket, Key=key)
            size = head["ContentLength"]
            if size > max_size_bytes:
                logger.debug("Skipping SHA256 for %s (size %d > limit %d)", key, size, max_size_bytes)
                return None

            response = self._client.get_object(Bucket=self._bucket, Key=key)
            sha256 = hashlib.sha256()
            for chunk in response["Body"].iter_chunks(chunk_size=8192):
                sha256.update(chunk)
            return sha256.hexdigest()
        except ClientError as e:
            logger.warning("SHA256 calculation failed for %s: %s", key, e)
            return None

    @property
    def bucket_name(self) -> str:
        return self._bucket
