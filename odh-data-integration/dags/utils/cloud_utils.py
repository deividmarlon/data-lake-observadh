import io
import os
from urllib3 import PoolManager, Timeout
from urllib3.util.retry import Retry
from minio import Minio

import boto3
from botocore.config import Config
from botocore.client import BaseClient

from minio.error import S3Error

from typing import BinaryIO, Optional, Union, List, Tuple
import logging
import tempfile

def get_cloud_client(
    url: str,
    access_key: str,
    secret_key: str,
    client_type: str = "minio",
    region_name: Optional[str] = None,
    secure: Optional[bool] = None,
    logger: Optional[logging.Logger] = None
) -> Union[Minio, boto3.client]:
    if not url or not access_key or not secret_key:
        raise ValueError("Credenciais ou URL do endpoint estão faltando.")

    client_type = client_type.lower()
    try:
        if client_type == "minio":
            if secure is None:
                secure = url.startswith("https")

            cleaned_url = url.replace("http://", "").replace("https://", "")

            http_client = PoolManager(                
                num_pools=32,
                maxsize=32,
                timeout=Timeout(connect=30, read=300),
                block=True,
                retries=Retry(
                    total=3,
                    connect=3,
                    read=3,
                    backoff_factor=0.5,
                    status_forcelist=[500, 502, 503, 504],
                    allowed_methods=False,
                ),
            )
            return Minio(
                cleaned_url,
                access_key=access_key,
                secret_key=secret_key,
                secure=secure,
                http_client=http_client
            )

        elif client_type == "aws":
            if not region_name:
                raise ValueError("A região AWS ('region_name') é obrigatória para client_type='aws'.")

            boto_config = Config(
                connect_timeout=30,
                read_timeout=300,
                retries={'max_attempts': 3},
                max_pool_connections=64,
            )

            return boto3.client(
                's3',
                aws_access_key_id=access_key,
                aws_secret_access_key=secret_key,
                region_name=region_name,
                endpoint_url=url,
                config=boto_config
            )

        else:
            raise ValueError("Tipo de cliente inválido. Use 'minio' ou 'aws'.")
    except Exception as e:
        msg = f"Erro ao instanciar cliente  {e}"
        if logger:
            logger.error(msg)
        else:
            print(msg)
        raise        

def upload_to_cloud_from_memory(
    folder_destination: str,
    file_bytes: bytes,
    bucket_name: str,
    object_name: str,
    client: Union[Minio, BaseClient]
) -> Tuple[bool, Union[str, None]]:
    try:
        data_stream = io.BytesIO(file_bytes)
        data_stream.seek(0)

        full_object_name = f"{folder_destination}/{object_name}".lstrip("/")
        duplicated = f"{object_name}/{object_name}"
        if duplicated in full_object_name:
            full_object_name = full_object_name.replace(duplicated, object_name)        

        if isinstance(client, Minio):
            result = client.put_object(
                bucket_name=bucket_name,
                object_name=full_object_name,
                data=data_stream,
                length=len(file_bytes),
            )
            version_id = result.version_id
        elif isinstance(client, BaseClient):
            response = client.upload_fileobj(
                Fileobj=data_stream,
                Bucket=bucket_name,
                Key=full_object_name,
            )
            version_id = response.get("VersionId")
            print(f"[AWS S3] Upload bem-sucedido com VersionId: {version_id}")
        else:
            raise ValueError(f"Tipo de cliente não suportado.")

        print(f"O arquivo foi upado com sucesso como '{full_object_name}' no bucket '{bucket_name}'")
        return True, version_id
    except Exception as e:
        print(f"Erro ao realizar o upload: {e}")
        return False, None

def upload_to_cloud_from_disk(
    folder_destination: str,
    file_path: str,
    bucket_name: str,
    object_name: str,
    client: Union[Minio, BaseClient]
) -> Tuple[bool, Union[str, None]]:
    try:
        full_object_name = f"{folder_destination}/{object_name}".lstrip("/")        
        duplicated = f"{object_name}/{object_name}"
        if duplicated in full_object_name:
            full_object_name = full_object_name.replace(duplicated, object_name)

        if isinstance(client, Minio):
            with open(file_path, 'rb') as f:
                file_size = os.path.getsize(file_path)
                result = client.put_object(
                    bucket_name=bucket_name,
                    object_name=full_object_name,
                    data=f,
                    length=file_size,
                )
                version_id = result.version_id

        elif isinstance(client, BaseClient):
            with open(file_path, 'rb') as f:
                response = client.upload_fileobj(
                    Fileobj=f,
                    Bucket=bucket_name,
                    Key=full_object_name,
                )
                version_id = response.get("VersionId")
        else:
            raise ValueError(f"Tipo de cliente não suportado.")

        print(f"O arquivo '{file_path}' foi upado com sucesso como '{full_object_name}' no bucket '{bucket_name}'")
        return True, version_id
    except Exception as e:
        print(f"Erro ao realizar o upload: {e}")
        return False, None

def upload_to_cloud_from_stream(
    folder_destination: str,
    file_stream: BinaryIO,
    content_length: Optional[int],
    bucket_name: str,
    object_name: str,
    client: Union[Minio, BaseClient],
    part_size: int = 8 * 1024 * 1024
) -> bool:

    
    full_key = f"{folder_destination.rstrip('/')}/{object_name}".lstrip("/")

    try:
        if isinstance(client, Minio):
            print("[INFO] Detetado MinIO client — verificando content_length")

            if content_length is None:
                print("[WARN] MinIO exige content_length — armazenando temporariamente...")
                with tempfile.TemporaryFile() as tmp:
                    total = 0
                    while True:
                        chunk = file_stream.read(8192)
                        if not chunk:
                            break
                        tmp.write(chunk)
                        total += len(chunk)
                    tmp.seek(0)
                    content_length = total
                    file_stream = tmp
                    print(f"[DEBUG] Tamanho detectado: {content_length} bytes")

                    client.put_object(
                        bucket_name=bucket_name,
                        object_name=full_key,
                        data=file_stream,
                        length=content_length
                    )
            else:
                file_stream.seek(0)
                client.put_object(
                    bucket_name=bucket_name,
                    object_name=full_key,
                    data=file_stream,
                    length=content_length
                )

            print(f"[INFO] Upload concluído para MinIO: {full_key}")
            return True

        elif isinstance(client, BaseClient):
            print("[INFO] Detetado boto3 client — usando upload multipart")

            mpu = client.create_multipart_upload(Bucket=bucket_name, Key=full_key)
            upload_id = mpu['UploadId']
            parts = []
            part_number = 1

            while True:
                chunk = file_stream.read(part_size)
                if not chunk:
                    break

                response = client.upload_part(
                    Bucket=bucket_name,
                    Key=full_key,
                    PartNumber=part_number,
                    UploadId=upload_id,
                    Body=io.BytesIO(chunk)
                )
                parts.append({
                    'PartNumber': part_number,
                    'ETag': response['ETag']
                })
                print(f"[DEBUG] Parte {part_number} enviada")
                part_number += 1

            client.complete_multipart_upload(
                Bucket=bucket_name,
                Key=full_key,
                UploadId=upload_id,
                MultipartUpload={'Parts': parts}
            )

            print(f"[INFO] Upload multipart concluído: {full_key}")
            return True

        else:
            raise ValueError("Cliente não suportado. Use boto3 (BaseClient) ou MinIO.")

    except Exception as e:
        print(f"[ERROR] Falha no upload: {e}")
        if isinstance(client, BaseClient) and 'upload_id' in locals():
            try:
                client.abort_multipart_upload(
                    Bucket=bucket_name,
                    Key=full_key,
                    UploadId=upload_id
                )
                print("[INFO] Upload multipart abortado com sucesso.")
            except Exception as abort_err:
                print(f"[ERROR] Falha ao abortar upload: {abort_err}")
        return False

def cloud_object_exists(
    client: Union[Minio, BaseClient],
    bucket_name: str,
    object_name: str
) -> bool:
    try:
        if isinstance(client, Minio):
            try:
                client.stat_object(bucket_name, object_name)
                return True
            except S3Error as e:
                if e.code in ["NoSuchKey", "NoSuchObject"]:
                    return False
                raise

        elif isinstance(client, BaseClient):
            try:
                client.head_object(Bucket=bucket_name, Key=object_name)
                return True
            except client.exceptions.ClientError as e:
                if e.response["Error"]["Code"] == "404":
                    return False
                raise

        else:
            raise ValueError(f"Tipo de cliente não suportado.")

    except Exception as e:
        print(f"Erro ao verificar existência do objeto: {e}")
        raise

def list_cloud_objects(
    client: Union[Minio, BaseClient],
    bucket: str,
    prefix: str = "",
    recursive: bool = False,
    parts: bool = False
) -> List[str]:
    try:
        objects = []
        if isinstance(client, Minio):
            for obj in client.list_objects(bucket, prefix=prefix, recursive=recursive):
                objects.append(obj.object_name)
        elif isinstance(client, BaseClient):
            paginator = client.get_paginator("list_objects_v2")
            pages = paginator.paginate(Bucket=bucket, Prefix=prefix)
            for page in pages:
                for obj in page.get("Contents", []):
                    objects.append(obj["Key"])
        else:
            raise ValueError("Tipo de cliente não suportado. Use boto3.client('s3') ou Minio().")

        if parts:
            objects = list({name.rsplit("_", 1)[0] for name in objects})

        return objects

    except Exception as e:
        print(f"Erro ao listar objetos no bucket: {e}")
        raise

def download_file(
    client: Union[Minio, BaseClient],
    bucket: str,
    object_path: str,
    version_id: Optional[str] = None,
    output_path: Optional[str] = None,
    shared_tmp_dir: str = "/opt/shared" 
) -> str:

    if output_path:
        local_path = output_path
    else:
        os.makedirs(shared_tmp_dir, exist_ok=True)
        filename = os.path.basename(object_path)
        local_path = os.path.join(shared_tmp_dir, filename)

    try:
        if isinstance(client, Minio):
            client.fget_object(
                bucket_name=bucket,
                object_name=object_path,
                file_path=local_path,
                version_id=version_id
            )
        elif isinstance(client, BaseClient):
            if version_id:
                resp = client.get_object(Bucket=bucket, Key=object_path, VersionId=version_id)
            else:
                resp = client.get_object(Bucket=bucket, Key=object_path)

            with open(local_path, "wb") as f:
                for chunk in resp["Body"].iter_chunks(chunk_size=1024 * 1024):
                    if chunk:
                        f.write(chunk)

            etag = resp.get("ETag", "").strip('"') if isinstance(resp.get("ETag"), str) else resp.get("ETag")
            print(f"[INFO] Download concluído (S3){' v='+version_id if version_id else ''}: {object_path} → {local_path} (ETag={etag})")
            return local_path
        else:
            raise ValueError("Tipo de cliente não suportado.")

        print(f"[INFO] Download concluído: {object_path} → {local_path}")
        return local_path

    except Exception as e:
        print(f"[ERRO] Falha ao baixar o arquivo {object_path}: {e}")
        raise

def download_folder(
    client: Union[Minio, BaseClient],
    bucket: str,
    prefix: str,
    shared_tmp_dir: str = "/opt/shared",
    recursive: bool = True,
    overwrite: bool = True,
    include_suffixes: Optional[List[str]] = None,
    exclude_suffixes: Optional[List[str]] = None
) -> Tuple[List[str], List[Tuple[str, str]]]:

    def _skip(key: str) -> bool:
        if key.endswith("/"):
            return True
        if include_suffixes and not any(key.endswith(s) for s in include_suffixes):
            return True
        if exclude_suffixes and any(key.endswith(s) for s in exclude_suffixes):
            return True
        return False

    os.makedirs(shared_tmp_dir, exist_ok=True)

    files = list_cloud_objects(client=client, bucket=bucket, prefix=prefix, recursive=recursive)

    downloaded, failures = [], []

    file_name_no_ext = os.path.splitext(os.path.basename(prefix))[0]
    target_dir_path = os.path.join(shared_tmp_dir, file_name_no_ext)
    os.makedirs(target_dir_path, exist_ok=True)

    for key in files:
        if _skip(key):
            continue

        rel = key[len(prefix):].lstrip("/") if key.startswith(prefix) else key
        local_path = os.path.join(target_dir_path, rel)
        os.makedirs(os.path.dirname(local_path), exist_ok=True)

        if not overwrite and os.path.exists(local_path):
            downloaded.append(local_path)
            continue

        try:
            download_file(
                client=client,
                bucket=bucket,
                object_path=key,
                output_path=local_path
            )
            downloaded.append(local_path)
        except Exception as e:
            failures.append((key, str(e)))

    print(f"[INFO] Planejados: {len(files)} | Baixados/Existentes: {len(downloaded)} | Falhas: {len(failures)}")
    return target_dir_path, downloaded, failures

def dispose_cloud_client(cloud_client):
    try:
        if isinstance(cloud_client, Minio):
            http_client = getattr(cloud_client, "_http", None)
            if hasattr(http_client, "clear"):
                http_client.clear()
                print("MinIO http_client liberado.")
        elif hasattr(cloud_client, "_endpoint") and hasattr(cloud_client._endpoint, "http_session"):
            cloud_client._endpoint.http_session.close()
            print("boto3 http_session encerrada.")
    except Exception as e:
        print(f"[WARNING] Falha ao liberar cliente de nuvem: {e}")

def upload_directory_to_cloud(
    client: Union[Minio, BaseClient],
    bucket_name: str,
    local_directory: str,
    folder_destination: str
) -> tuple[bool, None]:
    try:
        for root, _, files in os.walk(local_directory):
            for filename in files:
                local_path = os.path.join(root, filename)
                
                relative_path = os.path.relpath(local_path, local_directory)
                
                object_name = os.path.join(folder_destination, relative_path).replace("\\", "/")

                upload_to_cloud_from_disk(
                    client=client,
                    bucket_name=bucket_name,
                    file_path=local_path,
                    object_name=object_name,
                    folder_destination=""
                )
        return True, None
    except Exception as e:
        print(f"Erro ao fazer upload do diretório {local_directory}: {e}")
        return False, None



def delete_from_cloud(
    client: Union[Minio, BaseClient],
    bucket: str,
    prefix: str,
    recursive: bool = True
) -> None:
    norm_prefix = prefix.lstrip("/")

    objects = list_cloud_objects(client=client, bucket=bucket, prefix=norm_prefix, recursive=recursive)

    if not objects and not norm_prefix.endswith("/"):
        try:
            if isinstance(client, Minio):
                client.stat_object(bucket, norm_prefix)
                objects = [norm_prefix]
            elif isinstance(client, BaseClient):
                client.head_object(Bucket=bucket, Key=norm_prefix)
                objects = [norm_prefix]
        except Exception:
            pass

    if not objects:
        return

    print(f"[INFO] Encontrados {len(objects)} objetos para deletar.")

    if isinstance(client, Minio):
        for key in objects:
            client.remove_object(bucket, key)
            print(f"[OK] {key} removido")
    elif isinstance(client, BaseClient):
        for key in objects:
            client.delete_object(Bucket=bucket, Key=key)
            print(f"[OK] {key} removido")
    else:
        raise ValueError("Tipo de cliente não suportado.")

    print("[INFO] Deleção concluída.")
