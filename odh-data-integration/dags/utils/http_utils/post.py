import io
import os
import sys
import time
import uuid
import json as _json
import logging
import tempfile
from typing import Optional, Tuple, Union, List, Literal, Dict, Any
from urllib import request, error
from urllib.parse import urlencode
from concurrent.futures import ThreadPoolExecutor, as_completed

DownloadType = Literal['disk', 'memory', 'stream']

DEFAULT_HEADERS = {
    "User-Agent": "ODH-DataLakeDownloader/0.0.1 (+https://odh.example)",
    "Accept": "*/*",
}


RemoteObject = Dict[str, Any]

def _log_print_or_logger(logger: Optional[logging.Logger], level: str, msg: str):
    if logger:
        getattr(logger, level)(msg)
    else:
        print(f"[{level.upper()}] {msg}")


def _ensure_parent_dir(path: str):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)


def _encode_multipart_formdata(
    fields: Optional[Dict[str, Any]],
    files: Optional[List[Dict[str, Any]]],
) -> Tuple[bytes, str]:
    boundary = f"----ODHFormBoundary{uuid.uuid4().hex}"
    line = b"\r\n"
    chunks: List[bytes] = []

    if fields:
        for k, v in fields.items():
            if v is None:
                v = ""
            if not isinstance(v, (str, bytes, bytearray)):
                v = str(v)
            v_bytes = v.encode("utf-8") if isinstance(v, str) else bytes(v)
            chunks.extend([
                f"--{boundary}".encode("ascii"), line,
                f'Content-Disposition: form-data; name="{k}"'.encode("utf-8"), line,
                b"", line,
                v_bytes, line,
            ])

    if files:
        for f in files:
            name = f["name"]
            filename = f["filename"]
            content = f["content"]
            ctype = f.get("content_type") or "application/octet-stream"
            if not isinstance(content, (bytes, bytearray)):
                raise TypeError(f"[multipart] 'content' deve ser bytes para {name}/{filename}")
            chunks.extend([
                f"--{boundary}".encode("ascii"), line,
                f'Content-Disposition: form-data; name="{name}"; filename="{filename}"'.encode("utf-8"), line,
                f"Content-Type: {ctype}".encode("ascii"), line,
                b"", line,
                bytes(content), line,
            ])

    chunks.extend([f"--{boundary}--".encode("ascii"), line])
    body = b"".join(chunks)
    content_type = f"multipart/form-data; boundary={boundary}"
    return body, content_type


def post_file_to_http(
    remote_url: str,
    *,
    download_type: Optional[DownloadType] = None,
    local_path: Optional[str] = None,
    logger: Optional[logging.Logger] = None,
    timeout: float = 120.0,
    max_retries: int = 3,
    backoff_seconds: float = 2.0,
    headers: Optional[dict] = None,
    form: Optional[Dict[str, Any]] = None,
    files: Optional[List[Dict[str, Any]]] = None,
) -> Tuple[bool, Union[str, bytes, io.RawIOBase, None]]:
    _headers = {**DEFAULT_HEADERS, **(headers or {})}

    if files:
        body, ctype = _encode_multipart_formdata(form or {}, files)
        _headers["Content-Type"] = ctype
    else:
        encoded = urlencode(form or {}, doseq=True).encode("utf-8")
        body = encoded
        _headers.setdefault("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")

    for attempt in range(1, max_retries + 1):
        try:
            req = request.Request(remote_url, data=body, headers=_headers, method="POST")
            resp = request.urlopen(req, timeout=timeout)

            if resp.status == 404:
                _log_print_or_logger(logger, "error", f"HTTP 404: {remote_url}")
                return False, None

            if download_type == "stream":
                _log_print_or_logger(logger, "info", f"POST (stream) iniciado: {remote_url}")
                return True, resp

            elif download_type == "disk":
                if not local_path:
                    raise ValueError("Para download_type='disk', informe 'local_path'.")
                _ensure_parent_dir(local_path)
                with open(local_path, "wb") as f:
                    while True:
                        chunk = resp.read(1024 * 1024)
                        if not chunk:
                            break
                        f.write(chunk)
                _log_print_or_logger(logger, "info", f"POST -> disco concluído: {remote_url} -> {local_path}")
                resp.close()
                return True, local_path

            else:
                buffer = io.BytesIO()
                while True:
                    chunk = resp.read(1024 * 1024)
                    if not chunk:
                        break
                    buffer.write(chunk)
                buffer.seek(0)
                size = buffer.getbuffer().nbytes
                _log_print_or_logger(logger, "info", f"POST -> memória concluído: {remote_url} ({size} bytes)")
                resp.close()
                return True, buffer.getvalue()

        except error.HTTPError as e:
            if e.code == 404:
                _log_print_or_logger(logger, "error", f"HTTP 404: {remote_url}")
                return False, None
            _log_print_or_logger(logger, "warning", f"HTTPError ({e.code}) em POST {remote_url} (tentativa {attempt}/{max_retries})")
        except (error.URLError, TimeoutError) as e:
            _log_print_or_logger(logger, "warning", f"Conexão/timeout em POST: {remote_url} | {e} (tentativa {attempt}/{max_retries})")
        except Exception as e:
            _log_print_or_logger(logger, "warning", f"Erro inesperado em POST: {remote_url} | {e} (tentativa {attempt}/{max_retries})")

        if attempt < max_retries:
            time.sleep(backoff_seconds)

    return False, None


def _infer_local_path_from_url(download_dir: str, url: str) -> str:
    import os
    from urllib.parse import urlparse
    parsed = urlparse(url)
    fname = os.path.basename(parsed.path) or "post_response"
    return os.path.join(download_dir, fname)


def bulk_post(
    remote_objects: List[RemoteObject],
    *,
    download_type: Optional[DownloadType] = None,
    local_path: Optional[str] = None,
    max_concurrent: int = 3,
    timeout: float = 120.0,
    max_retries: int = 3,
    backoff_seconds: float = 2.0,
    logger: Optional[logging.Logger] = None,
) -> List[Dict[str, Any]]:
    _logger = logger or logging.getLogger("http_post_bulk")
    if not _logger.handlers:
        _logger.setLevel(logging.INFO)
        h = logging.StreamHandler(stream=sys.stdout)
        import logging as _logging
        h.setFormatter(_logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
        _logger.addHandler(h)

    results: List[Optional[Dict[str, Any]]] = [None] * len(remote_objects)

    def _resolve_local_path(obj: RemoteObject) -> Optional[str]:
        if download_type != "disk":
            return None

        obj_local = obj.get("local_path")
        if obj_local:
            if os.path.isdir(obj_local) or obj_local.endswith(os.sep):
                os.makedirs(obj_local, exist_ok=True)
                return _infer_local_path_from_url(obj_local, obj["url"])
            parent = os.path.dirname(os.path.abspath(obj_local))
            if parent:
                os.makedirs(parent, exist_ok=True)
            return obj_local

        if local_path:
            if os.path.isdir(local_path) or local_path.endswith(os.sep):
                os.makedirs(local_path, exist_ok=True)
                return _infer_local_path_from_url(local_path, obj["url"])
            parent = os.path.dirname(os.path.abspath(local_path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            return local_path

        base_dir = "./post_downloads"
        os.makedirs(base_dir, exist_ok=True)
        return _infer_local_path_from_url(base_dir, obj["url"])

    def _task(idx: int, obj: RemoteObject):
        url = obj["url"]
        headers = obj.get("headers")
        form = obj.get("form")
        files = obj.get("files")
        meta = obj.get("meta")
        target_path = _resolve_local_path(obj)

        ok, out = post_file_to_http(
            remote_url=url,
            download_type=download_type,
            local_path=target_path,
            logger=_logger,
            timeout=timeout,
            max_retries=max_retries,
            backoff_seconds=backoff_seconds,
            headers=headers,
            form=form,
            files=files,
        )

        if ok:
            if download_type == "disk":
                payload = {
                    "check": True,
                    "local_path": out,
                    "bytes": None,
                    "stream": None,
                    "download_details": {"url": url, "out": out, "meta": meta},
                    "fail": None,
                }
            elif download_type == "stream":
                payload = {
                    "check": True,
                    "local_path": None,
                    "bytes": None,
                    "stream": out,
                    "download_details": {"url": url, "out": "stream_open", "meta": meta},
                    "fail": None,
                }
            else:
                payload = {
                    "check": True,
                    "local_path": None,
                    "bytes": out,
                    "stream": None,
                    "download_details": {
                        "url": url,
                        "out": f"bytes={len(out) if isinstance(out, (bytes, bytearray)) else 'unknown'}",
                        "meta": meta,
                    },
                    "fail": None,
                }
            _logger.info(f"[OK] POST {url}")
            results[idx] = payload
            return

        fail_item = {"url": url, "reason": "post_failed", "meta": meta}
        _logger.error(f"[FAIL] POST {url} -> {fail_item['reason']}")
        results[idx] = {
            "check": False,
            "local_path": None,
            "bytes": None,
            "stream": None,
            "download_details": None,
            "fail": [fail_item],
        }

    with ThreadPoolExecutor(max_workers=max_concurrent) as ex:
        futs = [ex.submit(_task, i, obj) for i, obj in enumerate(remote_objects)]
        for fut in as_completed(futs):
            try:
                fut.result()
            except Exception as e:
                _logger.error(f"[FAIL] exceção em bulk_post: {e}")

    return [
        r if r is not None else {
            "check": False,
            "local_path": None,
            "bytes": None,
            "stream": None,
            "download_details": None,
            "fail": [ {"url":"<unknown>", "reason":"internal_none_result", "meta":None} ],
        }
        for r in results
    ]
