import os
import sys
import time

from minio import Minio
from minio.versioningconfig import VersioningConfig, ENABLED

MAX_WAIT_SECONDS = 120


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        print(f"[ERRO] Variável de ambiente obrigatória não definida: {name}")
        sys.exit(1)
    return value


def main() -> None:
    url = _required("MINIO_URL").replace("http://", "").replace("https://", "")
    client = Minio(
        url,
        access_key=_required("MINIO_ACCESS_KEY"),
        secret_key=_required("MINIO_SECRET_KEY"),
        secure=False,
    )

    bucket_raw = _required("MINIO_BUCKET_RAW")
    buckets = {
        bucket_raw: True,
        _required("MINIO_BUCKET_STANDARD"): False,
    }

    deadline = time.time() + MAX_WAIT_SECONDS
    while True:
        try:
            client.list_buckets()
            break
        except Exception as e:
            if time.time() > deadline:
                print(f"[ERRO] MinIO não respondeu em {MAX_WAIT_SECONDS}s: {e}")
                sys.exit(1)
            print(f"[WAIT] MinIO ainda não está pronto ({type(e).__name__}). Tentando de novo em 3s...")
            time.sleep(3)

    for bucket, versioned in buckets.items():
        if client.bucket_exists(bucket):
            print(f"[OK] Bucket já existe: {bucket}")
        else:
            client.make_bucket(bucket)
            print(f"[OK] Bucket criado: {bucket}")

        if versioned:
            client.set_bucket_versioning(bucket, VersioningConfig(ENABLED))
            status = client.get_bucket_versioning(bucket).status
            print(f"[OK] Versionamento em {bucket}: {status}")

    print("[OK] Buckets prontos.")


if __name__ == "__main__":
    main()
