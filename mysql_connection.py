import mysql.connector
from mysql.connector import pooling, Error
from contextlib import contextmanager
from typing import List, Dict, Any, Optional
import logging
from datetime import datetime

# Configurar logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class MySQLDatabase:
    """Clase optimizada para operaciones con MySQL"""
    
    def __init__(self, host: str = "localhost", user: str = "root", 
                 password: str = "", database: str = "planilla",
                 port: int = 3306, pool_size: int = 5):
        """
        Inicializa el pool de conexiones para mejor rendimiento.
        
        Args:
            host: Servidor MySQL
            user: Usuario de la base de datos
            password: Contraseña
            database: Nombre de la base de datos
            port: Puerto (default 3306)
            pool_size: Tamaño del pool de conexiones
        """
        self.pool_config = {
            "host": host,
            "user": user,
            "password": password,
            "database": database,
            "port": port,
            "autocommit": False,
            "charset": "utf8mb4",
            "use_unicode": True,
            "get_warnings": True,
            # Optimizaciones
            "connect_timeout": 10,
            "pool_size": pool_size,
            "pool_reset_session": True
        }
        
        try:
            self.connection_pool = pooling.MySQLConnectionPool(
                pool_name="planilla_pool",
                **self.pool_config
            )
            logger.info(f"Pool de conexiones creado: {pool_size} conexiones")
        except Error as e:
            logger.error(f"Error creando pool de conexiones: {e}")
            raise
    
    @contextmanager
    def get_connection(self):
        """
        Context manager para obtener conexión del pool.
        Maneja automáticamente commit/rollback y cierre.
        """
        conn = None
        try:
            conn = self.connection_pool.get_connection()
            yield conn
            conn.commit()
        except Error as e:
            if conn:
                conn.rollback()
            logger.error(f"Error en la base de datos: {e}")
            raise
        finally:
            if conn and conn.is_connected():
                conn.close()
    
    def execute_query(self, query: str, params: tuple = None, 
                     fetch_size: int = 1000) -> List[Dict[str, Any]]:
        """
        Ejecuta SELECT y retorna resultados como lista de diccionarios.
        
        Args:
            query: Consulta SQL
            params: Parámetros para la consulta
            fetch_size: Número de registros a traer por lote (optimización)
        """
        with self.get_connection() as conn:
            cursor = conn.cursor(dictionary=True, buffered=True)
            try:
                cursor.execute(query, params or ())
                
                # Para grandes volúmenes, usar fetchmany
                if cursor.rowcount > fetch_size:
                    results = []
                    while True:
                        rows = cursor.fetchmany(fetch_size)
                        if not rows:
                            break
                        results.extend(rows)
                    return results
                else:
                    return cursor.fetchall()
            finally:
                cursor.close()
    
    def execute_single(self, query: str, params: tuple = None) -> Optional[Dict[str, Any]]:
        """
        Ejecuta consulta que retorna un solo registro.
        """
        with self.get_connection() as conn:
            cursor = conn.cursor(dictionary=True)
            try:
                cursor.execute(query, params or ())
                return cursor.fetchone()
            finally:
                cursor.close()
    
    def execute_write(self, query: str, params: tuple = None) -> int:
        """
        Ejecuta INSERT, UPDATE o DELETE.
        Retorna el ID del último registro insertado o filas afectadas.
        """
        with self.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(query, params or ())
                # Para INSERT retorna lastrowid, para UPDATE/DELETE retorna rowcount
                return cursor.lastrowid if cursor.lastrowid else cursor.rowcount
            finally:
                cursor.close()
    
    def execute_many(self, query: str, params_list: List[tuple]) -> int:
        """
        Ejecuta múltiples INSERT/UPDATE de forma eficiente.
        """
        if not params_list:
            return 0
        
        with self.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.executemany(query, params_list)
                return cursor.rowcount
            finally:
                cursor.close()
    
    def bulk_insert(self, table: str, data: List[Dict[str, Any]], 
                   batch_size: int = 1000) -> int:
        """
        Inserta múltiples registros en lotes para mejor rendimiento.
        
        Args:
            table: Nombre de la tabla
            data: Lista de diccionarios con los datos
            batch_size: Tamaño de cada lote
        """
        if not data:
            return 0
        
        columns = list(data[0].keys())
        placeholders = ', '.join(['%s' for _ in columns])
        column_names = ', '.join([f"`{col}`" for col in columns])
        query = f"INSERT INTO `{table}` ({column_names}) VALUES ({placeholders})"
        
        total_inserted = 0
        
        # Procesar en lotes
        for i in range(0, len(data), batch_size):
            batch = data[i:i + batch_size]
            params_list = [tuple(row[col] for col in columns) for row in batch]
            total_inserted += self.execute_many(query, params_list)
            logger.info(f"Insertados {len(batch)} registros (Total: {total_inserted})")
        
        return total_inserted
    
    def call_procedure(self, proc_name: str, params: tuple = None) -> List[Dict[str, Any]]:
        """
        Ejecuta un procedimiento almacenado.
        """
        with self.get_connection() as conn:
            cursor = conn.cursor(dictionary=True)
            try:
                cursor.callproc(proc_name, params or ())
                results = []
                for result in cursor.stored_results():
                    results.extend(result.fetchall())
                return results
            finally:
                cursor.close()
    
    def execute_transaction(self, queries: List[tuple]) -> bool:
        """
        Ejecuta múltiples queries en una transacción.
        
        Args:
            queries: Lista de tuplas (query, params)
        
        Returns:
            True si la transacción fue exitosa
        """
        with self.get_connection() as conn:
            cursor = conn.cursor()
            try:
                for query, params in queries:
                    cursor.execute(query, params or ())
                return True
            except Error as e:
                logger.error(f"Error en transacción: {e}")
                raise
            finally:
                cursor.close()
    
    def table_exists(self, table_name: str) -> bool:
        """Verifica si una tabla existe"""
        query = """
            SELECT COUNT(*) as count 
            FROM information_schema.tables 
            WHERE table_schema = DATABASE() 
            AND table_name = %s
        """
        result = self.execute_single(query, (table_name,))
        return result['count'] > 0 if result else False
    
    def get_table_structure(self, table_name: str) -> List[Dict[str, Any]]:
        """Obtiene la estructura de una tabla"""
        return self.execute_query(f"DESCRIBE `{table_name}`")


# ===== EJEMPLO DE USO =====

if __name__ == "__main__":
    # Configuración de la base de datos
    db = MySQLDatabase(
        host="localhost",
        user="root",
        password="123456",  # Cambiar por tu password
        database="planilla",
        pool_size=5
    )
    
    # Crear tabla de ejemplo si no existe
    create_table_query = """
        CREATE TABLE IF NOT EXISTS empleados (
            id INT AUTO_INCREMENT PRIMARY KEY,
            nombre VARCHAR(100) NOT NULL,
            apellido VARCHAR(100) NOT NULL,
            cargo VARCHAR(50),
            salario DECIMAL(10, 2),
            departamento VARCHAR(50),
            fecha_ingreso DATE,
            activo BOOLEAN DEFAULT TRUE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
            INDEX idx_departamento (departamento),
            INDEX idx_activo (activo)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
    """
    
    db.execute_write(create_table_query)
    print("Tabla 'empleados' creada/verificada")
    
    # INSERT único
    insert_id = db.execute_write(
        """INSERT INTO empleados 
           (nombre, apellido, cargo, salario, departamento, fecha_ingreso) 
           VALUES (%s, %s, %s, %s, %s, %s)""",
        ("Juan", "Pérez", "Gerente", 5500.00, "Administración", "2024-01-15")
    )
    print(f"\nEmpleado insertado con ID: {insert_id}")
    
    # INSERT masivo (más eficiente para múltiples registros)
    empleados_nuevos = [
        {
            "nombre": "María",
            "apellido": "García",
            "cargo": "Analista",
            "salario": 3500.00,
            "departamento": "TI",
            "fecha_ingreso": "2024-02-01"
        },
        {
            "nombre": "Pedro",
            "apellido": "López",
            "cargo": "Desarrollador",
            "salario": 4000.00,
            "departamento": "TI",
            "fecha_ingreso": "2024-03-10"
        },
        {
            "nombre": "Ana",
            "apellido": "Martínez",
            "cargo": "Contador",
            "salario": 3800.00,
            "departamento": "Finanzas",
            "fecha_ingreso": "2023-11-20"
        },
        {
            "nombre": "Carlos",
            "apellido": "Rodríguez",
            "cargo": "Vendedor",
            "salario": 3000.00,
            "departamento": "Ventas",
            "fecha_ingreso": "2024-01-05"
        }
    ]
    
    filas_insertadas = db.bulk_insert("empleados", empleados_nuevos)
    print(f"Insertados {filas_insertadas} empleados en lote")
    
    # SELECT con filtros
    empleados_ti = db.execute_query(
        """SELECT id, nombre, apellido, cargo, salario, departamento 
           FROM empleados 
           WHERE departamento = %s AND activo = TRUE 
           ORDER BY salario DESC""",
        ("TI",)
    )
    
    print("\n=== Empleados de TI ===")
    for emp in empleados_ti:
        print(f"ID: {emp['id']} - {emp['nombre']} {emp['apellido']} - "
              f"{emp['cargo']} - ${emp['salario']:,.2f}")
    
    # SELECT con JOIN (ejemplo con tabla departamentos si existiera)
    salario_promedio = db.execute_single(
        """SELECT departamento, 
                  COUNT(*) as total_empleados,
                  AVG(salario) as salario_promedio,
                  MAX(salario) as salario_maximo
           FROM empleados 
           WHERE activo = TRUE
           GROUP BY departamento
           HAVING total_empleados > 0
           ORDER BY salario_promedio DESC
           LIMIT 1"""
    )
    
    if salario_promedio:
        print(f"\n=== Departamento con mayor salario promedio ===")
        print(f"Departamento: {salario_promedio['departamento']}")
        print(f"Empleados: {salario_promedio['total_empleados']}")
        print(f"Salario promedio: ${salario_promedio['salario_promedio']:,.2f}")
        print(f"Salario máximo: ${salario_promedio['salario_maximo']:,.2f}")
    
    # UPDATE
    filas_actualizadas = db.execute_write(
        """UPDATE empleados 
           SET salario = salario * 1.10 
           WHERE departamento = %s AND activo = TRUE""",
        ("TI",)
    )
    print(f"\n{filas_actualizadas} empleados de TI recibieron aumento del 10%")
    
    # Transacción (incrementar salario y registrar en log)
    try:
        queries = [
            ("UPDATE empleados SET salario = salario + %s WHERE id = %s", (500, insert_id)),
            # Aquí podrías insertar en una tabla de auditoría/log
        ]
        db.execute_transaction(queries)
        print("Transacción completada exitosamente")
    except Exception as e:
        print(f"Error en transacción: {e}")
    
    # Verificar estructura de tabla
    if db.table_exists("empleados"):
        estructura = db.get_table_structure("empleados")
        print("\n=== Estructura de la tabla empleados ===")
        for columna in estructura:
            print(f"{columna['Field']}: {columna['Type']} - "
                  f"NULL: {columna['Null']} - Key: {columna['Key']}")
    
    # Búsqueda con LIKE
    empleados_busqueda = db.execute_query(
        """SELECT nombre, apellido, cargo 
           FROM empleados 
           WHERE nombre LIKE %s OR apellido LIKE %s""",
        ("%ar%", "%ar%")
    )
    
    print(f"\n=== Empleados con 'ar' en nombre o apellido ===")
    for emp in empleados_busqueda:
        print(f"- {emp['nombre']} {emp['apellido']} ({emp['cargo']})")