import sqlite3
from contextlib import contextmanager
from typing import List, Dict, Any, Optional
import logging

# Configurar logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@contextmanager
def get_db_connection(db_path: str, timeout: float = 5.0):
    """
    Context manager para manejar conexiones de forma segura.
    Cierra automáticamente la conexión al salir.
    """
    conn = None
    try:
        conn = sqlite3.connect(db_path, timeout=timeout)
        # Retornar filas como diccionarios en lugar de tuplas
        conn.row_factory = sqlite3.Row
        # Habilitar foreign keys (desactivadas por defecto en SQLite)
        conn.execute("PRAGMA foreign_keys = ON")
        yield conn
        conn.commit()
    except sqlite3.Error as e:
        if conn:
            conn.rollback()
        logger.error(f"Error en la base de datos: {e}")
        raise
    finally:
        if conn:
            conn.close()


class SQLiteDB:
    """Clase optimizada para operaciones con SQLite"""
    
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._initialize_pragmas()
    
    def _initialize_pragmas(self):
        """Configura PRAGMAs para optimizar rendimiento"""
        with get_db_connection(self.db_path) as conn:
            # Mejora rendimiento en escrituras
            conn.execute("PRAGMA journal_mode = WAL")  # Write-Ahead Logging
            conn.execute("PRAGMA synchronous = NORMAL")  # Balance seguridad/velocidad
            conn.execute("PRAGMA cache_size = -64000")  # 64MB de cache
            conn.execute("PRAGMA temp_store = MEMORY")  # Tablas temp en RAM
    
    def execute_query(self, query: str, params: tuple = ()) -> List[Dict[str, Any]]:
        """
        Ejecuta una consulta SELECT y retorna resultados.
        """
        with get_db_connection(self.db_path) as conn:
            cursor = conn.execute(query, params)
            return [dict(row) for row in cursor.fetchall()]
    
    def execute_single(self, query: str, params: tuple = ()) -> Optional[Dict[str, Any]]:
        """
        Ejecuta una consulta que retorna un solo registro.
        """
        with get_db_connection(self.db_path) as conn:
            cursor = conn.execute(query, params)
            row = cursor.fetchone()
            return dict(row) if row else None
    
    def execute_write(self, query: str, params: tuple = ()) -> int:
        """
        Ejecuta INSERT, UPDATE o DELETE.
        Retorna el número de filas afectadas.
        """
        with get_db_connection(self.db_path) as conn:
            cursor = conn.execute(query, params)
            return cursor.rowcount
    
    def execute_many(self, query: str, params_list: List[tuple]) -> int:
        """
        Ejecuta múltiples inserts/updates de forma eficiente.
        """
        with get_db_connection(self.db_path) as conn:
            cursor = conn.executemany(query, params_list)
            return cursor.rowcount
    
    def bulk_insert(self, table: str, data: List[Dict[str, Any]]) -> int:
        """
        Inserta múltiples registros de forma optimizada.
        """
        if not data:
            return 0
        
        columns = list(data[0].keys())
        placeholders = ', '.join(['?' for _ in columns])
        column_names = ', '.join(columns)
        query = f"INSERT INTO {table} ({column_names}) VALUES ({placeholders})"
        
        params_list = [tuple(row[col] for col in columns) for row in data]
        return self.execute_many(query, params_list)
    
    def create_index(self, table: str, columns: List[str], unique: bool = False):
        """
        Crea un índice para optimizar consultas.
        """
        index_name = f"idx_{table}_{'_'.join(columns)}"
        unique_str = "UNIQUE" if unique else ""
        columns_str = ', '.join(columns)
        query = f"CREATE {unique_str} INDEX IF NOT EXISTS {index_name} ON {table} ({columns_str})"
        
        with get_db_connection(self.db_path) as conn:
            conn.execute(query)
            logger.info(f"Índice creado: {index_name}")


# ===== EJEMPLO DE USO =====

if __name__ == "__main__":
    # Inicializar base de datos
    db = SQLiteDB("SQLite.db")
    
    # Crear tabla de ejemplo
    with get_db_connection(db.db_path) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS usuarios (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                nombre TEXT NOT NULL,
                email TEXT UNIQUE NOT NULL,
                edad INTEGER,
                fecha_registro TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
    
    # Crear índice para búsquedas rápidas por email
    db.create_index("usuarios", ["email"], unique=True)
    
    # INSERT único
    db.execute_write(
        "INSERT INTO usuarios (nombre, email, edad) VALUES (?, ?, ?)",
        ("Juan Pérez", "juan@example.com", 30)
    )
    
    # INSERT masivo (más eficiente)
    usuarios_nuevos = [
        {"nombre": "María García", "email": "maria@example.com", "edad": 25},
        {"nombre": "Pedro López", "email": "pedro@example.com", "edad": 35},
        {"nombre": "Ana Martínez", "email": "ana@example.com", "edad": 28}
    ]
    filas_insertadas = db.bulk_insert("usuarios", usuarios_nuevos)
    print(f"Insertados {filas_insertadas} usuarios")
    
    # SELECT múltiples registros
    usuarios = db.execute_query(
        "SELECT * FROM usuarios WHERE edad > ? ORDER BY nombre",
        (25,)
    )
    print(f"\nUsuarios mayores de 25 años:")
    for usuario in usuarios:
        print(f"- {usuario['nombre']}: {usuario['email']} ({usuario['edad']} años)")
    
    # SELECT único registro
    usuario = db.execute_single(
        "SELECT * FROM usuarios WHERE email = ?",
        ("juan@example.com",)
    )
    if usuario:
        print(f"\nUsuario encontrado: {usuario['nombre']}")
    
    # UPDATE
    filas_actualizadas = db.execute_write(
        "UPDATE usuarios SET edad = ? WHERE email = ?",
        (31, "juan@example.com")
    )
    print(f"\nActualizadas {filas_actualizadas} filas")
    
    # DELETE
    filas_eliminadas = db.execute_write(
        "DELETE FROM usuarios WHERE edad < ?",
        (26,)
    )
    print(f"Eliminadas {filas_eliminadas} filas")