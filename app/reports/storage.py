import asyncio
import hashlib
import hmac
import re
from typing import Any, Protocol
from uuid import uuid4

import boto3
from botocore.exceptions import ClientError
from pydantic import SecretStr

from app.core.errors import ResourceNotFound
from app.core.types import ContractModel, NonEmptyStr, SHA256Hex

_TENANT_KEY = re.compile(r"^[A-Za-z0-9._-]+$")
_METADATA_KEY = re.compile(r"^[a-z0-9-]+$")


class ArtifactHashMismatch(ValueError):
    """Raised before bytes can be stored under an incorrect content hash."""


class ArtifactCollision(RuntimeError):
    """Raised when an immutable object key already has conflicting metadata."""


class StoredArtifact(ContractModel):
    tenant_key: NonEmptyStr
    content_hash: SHA256Hex
    object_key: NonEmptyStr
    size_bytes: int
    media_type: NonEmptyStr
    metadata: dict[str, str]


class ArtifactObject(StoredArtifact):
    body: bytes


class ArtifactStore(Protocol):
    """Content-addressed, write-once object storage for report artifacts.

    ``put_once`` is idempotent per ``(tenant_key, content_hash)``: storing
    identical bytes with identical metadata converges on the stored object, so
    a publish retry after a failed database commit safely reuses the orphaned
    object. The object stays invisible to the domain until a database row
    references it; garbage collection may delete only objects with no database
    reference. Any other bytes or metadata under an existing key raise
    ``ArtifactCollision`` instead of overwriting.
    """

    async def put_once(
        self,
        *,
        tenant_key: str,
        content_hash: str,
        body: bytes,
        media_type: str,
        metadata: dict[str, str],
    ) -> StoredArtifact: ...

    async def get(self, *, tenant_key: str, content_hash: str) -> ArtifactObject: ...


def _object_key(tenant_key: str, content_hash: str) -> str:
    if not _TENANT_KEY.fullmatch(tenant_key):
        raise ValueError("tenant_key is not safe for object storage")
    if not re.fullmatch(r"[0-9a-f]{64}", content_hash):
        raise ValueError("content_hash must be lowercase SHA-256 hex")
    return f"{tenant_key}/sha256/{content_hash}"


def _verify_hash(body: bytes, content_hash: str) -> None:
    if not hmac.compare_digest(
        hashlib.sha256(body).hexdigest(),
        content_hash,
    ):
        raise ArtifactHashMismatch("artifact bytes do not match content_hash")


def _validate_metadata(metadata: dict[str, str]) -> None:
    if any(not _METADATA_KEY.fullmatch(key) for key in metadata):
        raise ValueError("artifact metadata keys must use lowercase letters, digits, or hyphens")


def _not_found() -> ResourceNotFound:
    return ResourceNotFound(audit_context_id=uuid4())


class InMemoryArtifactStore:
    def __init__(self) -> None:
        self._objects: dict[str, ArtifactObject] = {}
        self._lock = asyncio.Lock()

    async def put_once(
        self,
        *,
        tenant_key: str,
        content_hash: str,
        body: bytes,
        media_type: str,
        metadata: dict[str, str],
    ) -> StoredArtifact:
        _verify_hash(body, content_hash)
        _validate_metadata(metadata)
        key = _object_key(tenant_key, content_hash)
        value = ArtifactObject(
            tenant_key=tenant_key,
            content_hash=content_hash,
            object_key=key,
            size_bytes=len(body),
            media_type=media_type,
            metadata=metadata,
            body=body,
        )
        async with self._lock:
            existing = self._objects.get(key)
            if existing is not None and existing != value:
                raise ArtifactCollision("immutable artifact key already exists")
            self._objects[key] = value
        return StoredArtifact(**value.model_dump(exclude={"body"}))

    async def get(self, *, tenant_key: str, content_hash: str) -> ArtifactObject:
        key = _object_key(tenant_key, content_hash)
        async with self._lock:
            value = self._objects.get(key)
        if value is None:
            raise _not_found()
        return value


class S3ArtifactStore:
    """S3-compatible adapter; every blocking SDK call crosses a thread boundary."""

    def __init__(
        self,
        *,
        endpoint_url: str,
        bucket: str,
        region: str,
        access_key: SecretStr,
        secret_key: SecretStr,
    ) -> None:
        self._bucket = bucket
        self._region = region
        self._client: Any = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            region_name=region,
            aws_access_key_id=access_key.get_secret_value(),
            aws_secret_access_key=secret_key.get_secret_value(),
        )

    async def put_once(
        self,
        *,
        tenant_key: str,
        content_hash: str,
        body: bytes,
        media_type: str,
        metadata: dict[str, str],
    ) -> StoredArtifact:
        _verify_hash(body, content_hash)
        _validate_metadata(metadata)
        key = _object_key(tenant_key, content_hash)
        return await asyncio.to_thread(
            self._put_once_sync,
            tenant_key,
            content_hash,
            key,
            body,
            media_type,
            metadata,
        )

    async def get(self, *, tenant_key: str, content_hash: str) -> ArtifactObject:
        key = _object_key(tenant_key, content_hash)
        return await asyncio.to_thread(self._get_sync, tenant_key, content_hash, key)

    def _ensure_bucket_sync(self) -> None:
        try:
            self._client.head_bucket(Bucket=self._bucket)
            return
        except ClientError as error:
            code = str(error.response.get("Error", {}).get("Code", ""))
            if code not in {"404", "NoSuchBucket", "NotFound"}:
                raise
        parameters: dict[str, Any] = {"Bucket": self._bucket}
        if self._region != "us-east-1":
            parameters["CreateBucketConfiguration"] = {
                "LocationConstraint": self._region
            }
        self._client.create_bucket(**parameters)

    def _put_once_sync(
        self,
        tenant_key: str,
        content_hash: str,
        key: str,
        body: bytes,
        media_type: str,
        metadata: dict[str, str],
    ) -> StoredArtifact:
        self._ensure_bucket_sync()
        try:
            head = self._client.head_object(Bucket=self._bucket, Key=key)
        except ClientError as error:
            code = str(error.response.get("Error", {}).get("Code", ""))
            if code not in {"404", "NoSuchKey", "NotFound"}:
                raise
        else:
            return self._stored_from_head(
                tenant_key,
                content_hash,
                key,
                head,
                expected_media_type=media_type,
                expected_metadata=metadata,
            )

        s3_metadata = {
            "content-sha256": content_hash,
            "tenant-key": tenant_key,
            **{f"meta-{key}": value for key, value in metadata.items()},
        }
        self._client.put_object(
            Bucket=self._bucket,
            Key=key,
            Body=body,
            ContentType=media_type,
            Metadata=s3_metadata,
        )
        return StoredArtifact(
            tenant_key=tenant_key,
            content_hash=content_hash,
            object_key=key,
            size_bytes=len(body),
            media_type=media_type,
            metadata=metadata,
        )

    def _get_sync(self, tenant_key: str, content_hash: str, key: str) -> ArtifactObject:
        self._ensure_bucket_sync()
        try:
            response = self._client.get_object(Bucket=self._bucket, Key=key)
        except ClientError as error:
            code = str(error.response.get("Error", {}).get("Code", ""))
            if code in {"404", "NoSuchKey", "NotFound"}:
                raise _not_found() from error
            raise
        body = response["Body"].read()
        _verify_hash(body, content_hash)
        s3_metadata = response.get("Metadata", {})
        if (
            s3_metadata.get("content-sha256") != content_hash
            or s3_metadata.get("tenant-key") != tenant_key
        ):
            raise ArtifactCollision("stored artifact identity metadata does not match its key")
        metadata = {
            key[5:]: value for key, value in s3_metadata.items() if key.startswith("meta-")
        }
        return ArtifactObject(
            tenant_key=tenant_key,
            content_hash=content_hash,
            object_key=key,
            size_bytes=len(body),
            media_type=response["ContentType"],
            metadata=metadata,
            body=body,
        )

    @staticmethod
    def _stored_from_head(
        tenant_key: str,
        content_hash: str,
        key: str,
        head: dict[str, Any],
        *,
        expected_media_type: str,
        expected_metadata: dict[str, str],
    ) -> StoredArtifact:
        s3_metadata = head.get("Metadata", {})
        actual_metadata = {
            item_key[5:]: value
            for item_key, value in s3_metadata.items()
            if item_key.startswith("meta-")
        }
        if (
            s3_metadata.get("content-sha256") != content_hash
            or s3_metadata.get("tenant-key") != tenant_key
            or head.get("ContentType") != expected_media_type
            or actual_metadata != expected_metadata
        ):
            raise ArtifactCollision("immutable artifact key already exists with other metadata")
        return StoredArtifact(
            tenant_key=tenant_key,
            content_hash=content_hash,
            object_key=key,
            size_bytes=int(head["ContentLength"]),
            media_type=head["ContentType"],
            metadata=actual_metadata,
        )
