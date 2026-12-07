import io
import os
import re
import ssl
import sys
import time
import logging
import tempfile
import datetime as dt
from urllib import request, error
from urllib.parse import urlparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Optional, Tuple, Union, List, Literal, Dict, Any

_SSL_NO_VERIFY = ssl.create_default_context()
_SSL_NO_VERIFY.check_hostname = False
_SSL_NO_VERIFY.verify_mode = ssl.CERT_NONE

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

def _ensure_parent_dir(path_like_file: str) -> None:
    parent = os.path.dirname(path_like_file)
    if parent:
        os.makedirs(parent, exist_ok=True)

class HTTPCheckError(Exception):
    pass


def http_head_exists(
    url: str,
    timeout: float = 30.0,
    headers: Optional[dict] = None,
    logger: Optional[logging.Logger] = None,
    raise_on_error: bool = False,
) -> bool:
    _headers = {**DEFAULT_HEADERS, **(headers or {})}
    not_found = (404, 410) if raise_on_error else (404,)
    head_error = None

    try:
        req = request.Request(url, method="HEAD", headers=_headers)
        with request.urlopen(req, timeout=timeout, context=_SSL_NO_VERIFY) as resp:
            return 200 <= resp.status < 400
    except error.HTTPError as e:
        if e.code in not_found:
            return False
        head_error = e
    except Exception as e:
        head_error = e

    try:
        req = request.Request(url, method="GET", headers={**_headers, "Range": "bytes=0-0"})
        with request.urlopen(req, timeout=timeout, context=_SSL_NO_VERIFY) as resp:
            return resp.status in (200, 206)
    except error.HTTPError as e:
        if not raise_on_error:
            return e.code != 404
        if e.code in not_found:
            return False
        raise HTTPCheckError(f"{url}: HTTP {e.code} (HEAD: {head_error})") from e
    except Exception as e:
        if not raise_on_error:
            return False
        raise HTTPCheckError(f"{url}: {type(e).__name__}: {e} (HEAD: {head_error})") from e

def _extract_filename_from_response(resp, remote_url):
    cd = resp.headers.get("Content-Disposition")
    if cd:
        match = re.search(r'filename\*?=(?:UTF-8\'\')?["\']?([^"\';]+)', cd)
        if match:
            return match.group(1)

    parsed = urlparse(remote_url)
    return os.path.basename(parsed.path)

def download_file_from_http(
    remote_url: str,
    download_type: Optional[DownloadType] = None,
    local_path: Optional[str] = None,
    logger: Optional[logging.Logger] = None,
    timeout: float = 120.0,
    max_retries: int = 3,
    backoff_seconds: float = 2.0,
    headers: Optional[dict] = None,
) -> Tuple[bool, Union[str, bytes, io.RawIOBase, None]]:
    _headers = {**DEFAULT_HEADERS, **(headers or {})}

    for attempt in range(1, max_retries + 1):
        try:
            req = request.Request(remote_url, headers=_headers, method="GET")
            resp = request.urlopen(req, timeout=timeout, context=_SSL_NO_VERIFY)

            if resp.status == 404:
                _log_print_or_logger(logger, "error", f"HTTP 404: {remote_url}")
                return False, None

            if download_type == 'stream':
                _log_print_or_logger(logger, "info", f"Download por stream iniciado: {remote_url}")
                return True, resp

            elif download_type == 'disk':
                if not local_path:
                    raise ValueError("Para download_type='disk', informe 'local_path'.")

                base_dir = local_path

                filename = _extract_filename_from_response(resp, remote_url)

                dest_path = os.path.join(base_dir, filename)

                _ensure_parent_dir(dest_path) 

                with open(dest_path, "wb") as f:
                    while True:
                        chunk = resp.read(1024 * 1024)
                        if not chunk:
                            break
                        f.write(chunk)

                _log_print_or_logger(logger, "info", f"Download para disco concluído: {remote_url} -> {dest_path}")
                resp.close()
                return True, dest_path

            else:
                buffer = io.BytesIO()
                while True:
                    chunk = resp.read(1024 * 1024)
                    if not chunk:
                        break
                    buffer.write(chunk)
                buffer.seek(0)
                size = buffer.getbuffer().nbytes
                _log_print_or_logger(logger, "info", f"Download em memória concluído: {remote_url} ({size} bytes)")
                resp.close()
                return True, buffer.getvalue()

        except error.HTTPError as e:
            if e.code == 404:
                _log_print_or_logger(logger, "error", f"HTTP 404: {remote_url}")
                return False, None
            _log_print_or_logger(logger, "warning", f"HTTPError ({e.code}) tentando {remote_url} (tentativa {attempt}/{max_retries})")
        except (error.URLError, TimeoutError) as e:
            _log_print_or_logger(logger, "warning", f"Erro de conexão/timeout: {remote_url} | {e} (tentativa {attempt}/{max_retries})")
        except Exception as e:
            _log_print_or_logger(logger, "warning", f"Erro inesperado: {remote_url} | {e} (tentativa {attempt}/{max_retries})")

        if attempt < max_retries:
            time.sleep(backoff_seconds)

    if download_type in (None, 'memory'):
        try:
            req = request.Request(remote_url, headers=_headers, method="GET")
            resp = request.urlopen(req, timeout=timeout, context=_SSL_NO_VERIFY)
            fd, tmp_path = tempfile.mkstemp(prefix="http_", suffix=os.path.basename(remote_url))
            os.close(fd)
            with open(tmp_path, "wb") as f:
                while True:
                    chunk = resp.read(1024 * 1024)
                    if not chunk:
                        break
                    f.write(chunk)
            resp.close()
            _log_print_or_logger(logger, "info", f"Download automático: memória falhou, salvo no disco: {tmp_path}")
            return True, tmp_path
        except Exception as e2:
            _log_print_or_logger(logger, "error", f"Fallback memória->disco falhou: {remote_url} | {e2}")

    return False, None

def _infer_local_path_from_url(download_dir: str, url: str) -> str:
    parsed = urlparse(url)
    fname = os.path.basename(parsed.path) or "download"
    return os.path.join(download_dir, fname)

def bulk_download(
    remote_objects: List[RemoteObject],
    download_type: Optional[DownloadType] = None,
    local_path: Optional[str] = None,
    max_concurrent: int = 3,
    timeout: float = 120.0,
    max_retries: int = 3,
    backoff_seconds: float = 2.0,
    logger: Optional[logging.Logger] = None,
) -> List[Dict[str, Any]]:
    _logger = logger or logging.getLogger("http_bulk")
    if not _logger.handlers:
        _logger.setLevel(logging.INFO)
        h = logging.StreamHandler(stream=sys.stdout)
        h.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
        _logger.addHandler(h)

    results: List[Optional[Dict[str, Any]]] = [None] * len(remote_objects)

    def _resolve_local_path(obj: RemoteObject) -> Optional[str]:
        if download_type != 'disk':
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

        base_dir = "./downloads"
        os.makedirs(base_dir, exist_ok=True)
        return _infer_local_path_from_url(base_dir, obj["url"])

    def _task(idx: int, obj: RemoteObject):
        url = obj["url"]
        headers = obj.get("headers")
        meta = obj.get("meta")
        target_path = _resolve_local_path(obj)

        ok, out = download_file_from_http(
            remote_url=url,
            download_type=download_type,
            local_path=target_path,
            logger=_logger,
            timeout=timeout,
            max_retries=max_retries,
            backoff_seconds=backoff_seconds,
            headers=headers,
        )

        if ok:
            if download_type == 'disk':
                payload = {
                    "check": True,
                    "local_path": out,
                    "bytes": None,
                    "stream": None,
                    "download_details": {"url": url, "out": out, "meta": meta},
                    "fail": None,
                }
            elif download_type == 'stream':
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
            _logger.info(f"[OK] {url}")
            results[idx] = payload
        else:
            fail_item = {"url": url, "reason": "download_failed", "meta": meta}
            _logger.error(f"[FAIL] {url} -> {fail_item['reason']}")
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
                _logger.error(f"[FAIL] exceção em bulk_download: {e}")

    return [r if r is not None else {
        "check": False,
        "local_path": None,
        "bytes": None,
        "stream": None,
        "download_details": None,
        "fail": [ {"url":"<unknown>", "reason":"internal_none_result", "meta":None} ],
    } for r in results]