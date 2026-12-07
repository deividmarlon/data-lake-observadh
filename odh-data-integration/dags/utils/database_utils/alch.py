from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
from typing import Any, Tuple, Optional, Dict, List, Union
import logging

def create_db_engine(
    conn_string: str,
    pool_size: int = 10,
    max_overflow: int = 20,
    pool_timeout: int = 30,
    pool_recycle: int = 3600,
    echo: bool = False,
    logger: Optional[logging.Logger] = None
) -> Engine:
    try:
        engine = create_engine(
            conn_string,
            pool_size=pool_size,
            max_overflow=max_overflow,
            pool_timeout=pool_timeout,
            pool_recycle=pool_recycle,
            echo=echo
        )
        if logger:
            logger.info("Engine de banco de dados criado com sucesso.")
        else:
            print("Engine de banco de dados criado com sucesso.")
        return engine
    except SQLAlchemyError as e:
        msg = f"Erro ao criar engine: {e}"
        if logger:
            logger.error(msg)
        else:
            print(f"[ERROR] {msg}")
        raise RuntimeError(msg)

def execute_query(
    engine: Engine,
    query: str,
    params: Optional[Dict] = None,
    logger: Optional[logging.Logger] = None
) -> Tuple[bool, Optional[str]]:
    try:
        with engine.begin() as conn:
            conn.execute(text(query), params or {})
        if logger:
            logger.info(f"Query executada com sucesso: {query}")
        else:
            print(f"Query executada com sucesso: {query}")
        return True, None
    except SQLAlchemyError as e:
        msg = f"Erro ao executar query: {e}"
        if logger:
            logger.error(msg)
        else:
            print(f"[ERROR] {msg}")
        return False, msg

def fetch_all(
    engine: Engine,
    query: str,
    params: Optional[Dict] = None,
    logger: Optional[logging.Logger] = None
) -> Tuple[bool, Union[List[Dict], None]]:
    try:
        with engine.connect() as conn:
            result = conn.execute(text(query), params or {})
            records = [dict(row._mapping) for row in result]
        if logger:
            logger.info(f"Consulta executada com sucesso: {query}")
        return True, records
    except SQLAlchemyError as e:
        msg = f"Erro ao executar consulta: {e}"
        if logger:
            logger.error(msg)
        else:
            print(f"[ERROR] {msg}")
        return False, None

def fetch_one(
    engine: Engine,
    query: str,
    params: Optional[Dict] = None,
    logger: Optional[logging.Logger] = None
) -> Tuple[bool, Optional[Dict]]:
    try:
        with engine.connect() as conn:
            result = conn.execute(text(query), params or {})
            row = result.fetchone()
            record = dict(row._mapping) if row else None
        if logger:
            logger.info(f"Consulta fetch_one executada com sucesso: {query}")
        else:
            print(f"Consulta fetch_one executada com sucesso: {query}")            
        return True, record
    except SQLAlchemyError as e:
        msg = f"Erro ao executar consulta fetch_one: {e}"
        if logger:
            logger.error(msg)
        else:
            print(f"[ERROR] {msg}")
        return False, None

def insert(
    engine: Engine,
    query: str,
    params: Union[Dict[str, Any], List[Dict[str, Any]]],
    logger: Optional[logging.Logger] = None
) -> bool:
    try:
        with engine.begin() as conn:
            if isinstance(params, list):
                conn.execute(text(query), params)
            else:
                conn.execute(text(query), [params])
        if logger:
            logger.info(f"Comando INSERT executado com sucesso: {query} | params: {params}")
        else:
            print(f"Comando INSERT executado com sucesso: {query} | params: {params}")                        
        return True
    except SQLAlchemyError as e:
        msg = f"Erro ao executar comando INSERT: {e}"
        if logger:
            logger.error(msg)
        else:
            print(f"[ERROR] {msg}")
        return False

def update(
    engine: Engine,
    query: str,
    params: Dict[str, Any],
    logger: Optional[logging.Logger] = None
) -> int:
    try:
        with engine.begin() as conn:
            result = conn.execute(text(query), params)
            rows_affected = result.rowcount
        if logger:
            logger.info(f"Comando UPDATE executado com sucesso: {query} | params: {params} | Linhas afetadas: {rows_affected}")
        else:
            print(f"Comando UPDATE executado com sucesso: {query} | params: {params} | Linhas afetadas: {rows_affected}")            
        return rows_affected
    except SQLAlchemyError as e:
        msg = f"Erro ao executar comando UPDATE: {e}"
        if logger:
            logger.error(msg)
        else:
            print(f"[ERROR] {msg}")
        return 0
    
def delete(
    engine: Engine,
    query: str,
    params: Dict[str, Any],
    logger: Optional[logging.Logger] = None
) -> int:
    try:
        with engine.begin() as conn:
            result = conn.execute(text(query), params)
            rows_affected = result.rowcount
        if logger:
            logger.info(f"Comando DELETE executado com sucesso: {query} | params: {params} | Linhas afetadas: {rows_affected}")
        else:
            print(f"Comando DELETE executado com sucesso: {query} | params: {params} | Linhas afetadas: {rows_affected}")                        
        return rows_affected
    except SQLAlchemyError as e:
        msg = f"Erro ao executar comando DELETE: {e}"
        if logger:
            logger.error(msg)
        else:
            print(f"[ERROR] {msg}")
        raise 
    
def execute_transaction(
    engine: Engine,
    operations: List[Tuple[str, Dict[str, Any]]],
    logger: Optional[logging.Logger] = None
) -> None:
    try:
        with engine.begin() as conn:
            for query, params in operations:
                conn.execute(text(query), params)
        if logger:
            logger.info(f"Transação executada com sucesso com {len(operations)} operações.")
        else:
            print(f"Transação executada com sucesso com {len(operations)} operações.")                                    
    except SQLAlchemyError as e:
        msg = f"Erro ao executar transação: {e}"
        if logger:
            logger.error(msg)
        else:
            print(f"[ERROR] {msg}")
        raise

def dispose_engine(engine: Engine, logger: Optional[logging.Logger] = None) -> None:
    try:
        engine.dispose()
        if logger:
            logger.info(f"Engine descartado com sucesso.")
        else:
            print(f"Engine descartado com sucesso.")   
    except Exception as e:
        if logger:
            logger.info(f"Erro ao descartar engine: {e}")
        else:
            print(f"Erro ao descartar engine: {e}")