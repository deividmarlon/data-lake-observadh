import io
import os
import time
import queue
import ftplib
import tempfile
import threading

from typing import Optional, List, Union, Tuple, Literal

import logging

DownloadType = Literal['disk', 'memory', 'stream']


class FTPListingError(RuntimeError):
    pass


def _nlst_or_empty(ftp: ftplib.FTP, folder: str, logger: Optional[logging.Logger] = None) -> List[str]:
    try:
        return ftp.nlst()
    except (ftplib.error_perm, ftplib.error_temp) as e:
        if str(e)[:3] in ("450", "550"):
            msg = f"[INFO] Pasta vazia (resposta do servidor: {e}): {folder}"
            logger.info(msg) if logger else print(msg)
            return []
        raise

class StreamingFTPReader(io.RawIOBase):
    def __init__(self, ftp: ftplib.FTP, remote_path: str, blocksize: int = 64*1024):
        super().__init__()
        self.queue = queue.Queue()
        self._eof = False
        self._exception = None
        self.blocksize = blocksize
        self.ftp = ftp
        self.remote_path = remote_path

        self.thread = threading.Thread(target=self._retr_thread, daemon=True)
        self.thread.start()

    def _retr_thread(self):
        try:
            def callback(data: bytes):
                self.queue.put(data)
            self.ftp.retrbinary(f"RETR {self.remote_path}", callback, blocksize=self.blocksize)
        except Exception as e:
            self._exception = e
        finally:
            self._eof = True
            self.queue.put(None)

    def read(self, size: int = -1) -> bytes:
        if self._exception:
            raise self._exception

        chunks = []
        total = 0

        while True:
            try:
                chunk = self.queue.get(timeout=30)
            except queue.Empty:
                raise IOError("Timeout esperando dados do FTP.")

            if chunk is None:
                break
            
            print(f"[READ] Chunk received: {len(chunk)} bytes")
            chunks.append(chunk)
            total += len(chunk)

            if 0 < size <= total:
                break

        return b''.join(chunks)

    def readable(self) -> bool:
        return True

def connect_to_ftp(
    url: str,
    max_attempts: int = 5,
    username: str = "",
    password: str = "",
    use_binary: bool = True,
    encoding: str = "latin-1",
    logger: Optional[logging.Logger] = None
) -> ftplib.FTP:
    ftp = ftplib.FTP(encoding=encoding)
    for attempt in range(max_attempts):
        try:
            ftp.connect(url, timeout=30)
            ftp.login(user=username, passwd=password)
            if use_binary:
                ftp.sendcmd("TYPE I")
            ftp.encoding = encoding
            print("FTP conectado com sucesso")
            return ftp
        except Exception as e:
            msg = f"Tentativa {attempt + 1} de {max_attempts} falhou: {e}"
            if logger:
                logger.error(msg)
            else:
                print(msg)
            if attempt < max_attempts - 1:
                time.sleep(10)
            else:
                raise
    return None

def ftp_validate_connection(
    ftp: ftplib.FTP,
    logger: Optional[logging.Logger] = None
) -> bool:
    try:
        ftp.voidcmd("NOOP")
        return True
    except ftplib.all_errors as e:
        if logger:
            logger.warning(f"Validação da conexão FTP falhou: {e}")
        else:
            print(f"[WARN] Validação da conexão FTP falhou: {e}")
        return False

def keep_connection_alive(
    ftp: ftplib.FTP,
    logger: Optional[logging.Logger] = None
) -> bool:
    try:
        ftp.voidcmd("NOOP")
        return True
    except ftplib.all_errors as e:
        msg = f"Falha ao manter a conexão FTP viva: {e}"
        if logger:
            logger.error(msg)
        else:
            print(f"[ERROR] {msg}")
        return False

def is_directory(
    ftp: ftplib.FTP,
    path: str,
    max_retries: int = 3,
    logger: Optional[logging.Logger] = None,
    raise_on_error: bool = False
) -> bool:
    last_error = None
    for attempt in range(max_retries):
        try:
            current = ftp.pwd()
            ftp.cwd(path)
            ftp.cwd(current)
            return True
        except ftplib.error_perm:
            return False
        except (ConnectionResetError, OSError) as e:
            msg = f"Conexão perdida ao verificar {path}. Tentativa {attempt+1} de {max_retries}. Erro: {e}"
            if logger:
                logger.error(msg)
            else:
                print(msg)
            last_error = e
    if raise_on_error:
        raise FTPListingError(f"Não foi possível verificar se '{path}' é pasta ou arquivo: {type(last_error).__name__}: {last_error}")
    return False

def list_ftp_folders(
    ftp: ftplib.FTP,
    folder_path: str,
    recursive: bool = False,
    include_hidden: bool = False,
    logger: Optional[logging.Logger] = None,
    strict: bool = False
) -> List[str]:
    folders = []

    try:
        ftp.cwd(folder_path)
        entries = _nlst_or_empty(ftp, folder_path, logger)

        for entry in entries:
            if not include_hidden and entry.startswith('.'):
                continue

            full_path = f"{folder_path}/{entry}".replace('//', '/')

            is_dir = is_directory(ftp, full_path, logger=logger, raise_on_error=strict)

            if is_dir:
                folders.append(full_path)
                if recursive:
                    folders.extend(list_ftp_folders(ftp, full_path, recursive=recursive, include_hidden=include_hidden, logger=logger, strict=strict))

    except FTPListingError:
        raise
    except Exception as e:
        msg = f"Erro ao acessar pasta {folder_path}: {type(e).__name__}: {e}"
        if logger:
            logger.error(msg)
        else:
            print(msg)
        if strict:
            raise FTPListingError(msg) from e

    return folders

def list_ftp_files(
    ftp: ftplib.FTP,
    folder_path: str,
    recursive: bool = False,
    include_hidden: bool = False,
    logger: Optional[logging.Logger] = None,
    strict: bool = False
) -> List[str]:
    files = []

    def _log(msg):
        if logger:
            logger.info(msg)
        else:
            print(msg)

    try:
        folders = [folder_path]
        if recursive:
            folders = list_ftp_folders(ftp, folder_path, recursive=True, include_hidden=include_hidden, logger=logger, strict=strict)
            folders.insert(0, folder_path)

        for folder in folders:
            current = ftp.pwd()
            try:
                ftp.cwd(folder)
                entries = _nlst_or_empty(ftp, folder, logger)

                for entry in entries:
                    if not include_hidden and entry.startswith('.'):
                        continue

                    full_path = f"{folder}/{entry}".replace('//', '/')
                    is_dir = is_directory(ftp, full_path, logger=logger, raise_on_error=strict)

                    if not is_dir:
                        files.append(full_path)
            except FTPListingError:
                raise
            except Exception as e:
                _log(f"Erro ao acessar pasta {folder}: {type(e).__name__}: {e}")
                if strict:
                    raise FTPListingError(f"Erro ao acessar pasta {folder}: {type(e).__name__}: {e}") from e
            finally:
                try:
                    ftp.cwd(current)
                except Exception:
                    if not strict:
                        raise

    except FTPListingError:
        raise
    except Exception as e:
        _log(f"Erro geral ao listar arquivos em {folder_path}: {e}")
        if strict:
            raise FTPListingError(f"Erro geral ao listar arquivos em {folder_path}: {type(e).__name__}: {e}") from e

    return files

def ftp_file_exists(
    ftp: ftplib.FTP,
    file_name: str,
    folder_path: Optional[str] = None,
    logger: Optional[logging.Logger] = None
) -> Tuple[bool, Optional[str]]:
    base_folder = folder_path or "/"
    recursive = folder_path is None

    try:
        files = list_ftp_files(ftp, base_folder, recursive=recursive,
                               logger=logger)

        for file_path in files:
            if file_path.split('/')[-1] == file_name:
                return True, file_path

    except Exception as e:
        msg = f"Erro ao verificar existência do arquivo '{file_name}': {e}"
        if logger:
            logger.error(msg)
        else:
            print(msg)

    return False, None

def ftp_directory_exists(
    ftp: ftplib.FTP,
    dir_name: str,
    folder_path: Optional[str] = None,
    return_path: bool = False,
    logger: Optional[logging.Logger] = None
) -> Union[bool, Optional[str]]:
    base_folder = folder_path or "/"
    recursive = folder_path is None

    try:
        folders = [base_folder]
        if recursive:
            folders = list_ftp_folders(ftp, base_folder, recursive=True, include_hidden=False, logger=logger)
            folders.insert(0, base_folder)

        for folder in folders:
            if folder.strip("/").split("/")[-1] == dir_name:
                return folder if return_path else True

    except Exception as e:
        msg = f"Erro ao verificar existência do diretório '{dir_name}': {e}"
        if logger:
            logger.error(msg)
        else:
            print(msg)

    return None if return_path else False
  
def download_file_from_ftp(
    ftp: ftplib.FTP,
    remote_path: str,
    download_type: Optional[DownloadType] = None,
    local_path: Optional[str] = None,
    logger: Optional[logging.Logger] = None
) -> Tuple[bool, Union[str, bytes, io.RawIOBase, None]]:
    try:
        if download_type == 'stream':
            stream = StreamingFTPReader(ftp, remote_path)
            if logger:
                logger.info(f"Download por stream iniciado: {remote_path}")
            else:
                print(f"Download por stream iniciado: {remote_path}")                
            return True, stream

        elif download_type == 'disk':
            if not local_path:
                raise ValueError("O parâmetro 'local_path' é obrigatório para download_type='disk'.")
            with open(local_path, 'wb') as f:
                ftp.retrbinary(f"RETR {remote_path}", f.write, blocksize=8192)
            if logger:
                logger.info(f"Download para disco concluído: {remote_path} -> {local_path}")
            else:
                print(f"Download para disco concluído: {remote_path} -> {local_path}")                                
            return True, local_path

        else:
            try:
                buffer = io.BytesIO()
                ftp.retrbinary(f"RETR {remote_path}", buffer.write, blocksize=8192)
                buffer.seek(0)
                if logger:
                    logger.info(f"Download automático: memória bem-sucedido: {remote_path}")
                else:
                    print(f"Download automático: memória bem-sucedido: {remote_path}")
                return True, buffer.getvalue()
            except Exception as mem_error:
                try:
                    _, tmp_path = tempfile.mkstemp(prefix="ftp_", suffix=os.path.basename(remote_path))
                    with open(tmp_path, 'wb') as f:
                        ftp.retrbinary(f"RETR {remote_path}", f.write, blocksize=8192)
                    if logger:
                        logger.info(f"Download automático: memória falhou, salvo no disco: {tmp_path}")
                    else:
                        print(f"Download automático: memória falhou, salvo no disco: {tmp_path}")
                    return True, tmp_path
                except Exception as disk_error:
                    msg = f"Erro ao tentar download automático (memória e disco falharam): {mem_error} | {disk_error}"
                    if logger:
                        logger.error(msg)
                    else:
                        print(f"[ERROR] {msg}")
                    raise RuntimeError(msg)

    except ftplib.all_errors as e:
        msg = f"Erro ao baixar arquivo FTP: {remote_path} | {e}"
        if logger:
            logger.error(msg)
        else:
            print(f"[ERROR] {msg}")
        raise RuntimeError(msg)


def download_file_from_ftp_folder(
    ftp: ftplib.FTP,
    folder_path: str,
    local_folder: Optional[str] = None,
    recursive: bool = False,
    include_hidden: bool = False,
    to_memory: bool = False,
    as_stream: bool = False,
    logger: Optional[logging.Logger] = None
) -> List[Tuple[str, Union[str, bytes, io.BytesIO]]]:
    if not to_memory and not local_folder:
        raise ValueError("O parâmetro 'local_folder' é obrigatório quando 'to_memory=False'.")

    downloaded = []

    files = list_ftp_files(
        ftp,
        folder_path,
        recursive=recursive,
        include_hidden=include_hidden,
        logger=logger
    )

    for file_path in files:
        local_path = None
        if not to_memory:
            relative_path = os.path.relpath(file_path, folder_path).lstrip("/")
            local_path = os.path.join(local_folder, relative_path)
            os.makedirs(os.path.dirname(local_path), exist_ok=True)

        success, result = download_file_from_ftp(
            ftp=ftp,
            remote_path=file_path,
            local_path=local_path,
            to_memory=to_memory,
            as_stream=as_stream,
            logger=logger
        )

        if success:
            downloaded.append((file_path, result))

    return downloaded

def get_directory_listing(
    ftp: ftplib.FTP, 
    path: str = ".",
    logger: Optional[logging.Logger] = None
) -> Tuple[List[str], List[str]]:

    directories = []
    files = []
    lines = []

    current = ftp.pwd()

    try:
        ftp.cwd(path)
        ftp.dir(lines.append)
    except ftplib.error_perm as e:
        msg = f"Erro ao acessar '{path}': {e}"
        if logger:
            logger.error(msg)
        else:
            print(msg)
        return [], []
    finally:
        try:
            ftp.cwd(current)
        except:
            pass

    for line in lines:
        if not line:
            continue

        parts = line.split(maxsplit=8)
        if len(parts) < 4:
            continue

        name = parts[-1]

        if name in ('.', '..'):
            continue

        is_unix_dir = line.startswith('d')
        is_windows_dir = '<DIR>' in line

        if is_unix_dir or is_windows_dir:
            directories.append(name)
        else:
            files.append(name)

    return directories, files

def list_files_recursive(
    ftp: ftplib.FTP, 
    path: str,
    logger: Optional[logging.Logger] = None
) -> List[str]:

    def _join_ftp_path(p1: str, p2: str) -> str:
        return f"{p1.rstrip('/')}/{p2.lstrip('/')}"

    if path.startswith("./"):
        path = path[2:]

    if not path.startswith("/"):
        path = "/" + path

    all_files_found = []

    try:
        current_dirs, current_files = get_directory_listing(ftp, path, logger)
    except Exception as e:
        msg = f"Falha ao processar diretório '{path}': {e}"
        print(msg)
        return []

    for file_name in current_files:
        full_file_path = _join_ftp_path(path, file_name)
        all_files_found.append(full_file_path)

    for dir_name in current_dirs:
        full_dir_path = _join_ftp_path(path, dir_name)
        files_in_subdir = list_files_recursive(ftp, full_dir_path, logger)
        all_files_found.extend(files_in_subdir)

    return all_files_found


