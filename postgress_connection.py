import psycopg2
from psycopg2 import pool, Error, extras
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
from contextlib import contextmanager
from typing import List, Dict, Any, Optional, Union
import logging
from datetime import datetime

# Configurar logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class PostgreSQLDatabase:
    """Clase optimizada para operaciones con PostgreSQL"""
    
    def __init__(self, host: str = "localhost", user: str = "postgres", 
                 password: str = "", database: str = "planilla",
                 port: int = 5432, min_conn: int = 2, max_conn: int = 10):
        """
        Inicializa el pool de conexiones para mejor rendimiento.
        
        Args:
            host: Servidor PostgreSQL
            user: Usuario de la base de datos
            password: Contraseña
            database: Nombre de la base de datos
            port: Puerto (default 5432)
            min_conn: Mínimo de conexiones en el pool
            max_conn: Máximo de conexiones en el pool
        """
        try:
            self.connection_pool = pool.ThreadedConnectionPool(
                minconn=min_conn,
                maxconn=max_conn,
                host=host,
                port=port,
                user=user,
                password=password,
                database=database,
                # Optimizaciones
                connect_timeout=10,
                keepalives=1,
                keepalives_idle=30,
                keepalives_interval=10,
                keepalives_count=5,
                # Configuración de cliente
                options="-c statement_timeout=30000"  # 30 segundos timeout
            )
            logger.info(f"Pool de conexiones creado: {min_conn}-{max_conn} conexiones")
        except Error as e:
            logger.error(f"Error creando pool de conexiones: {e}")
            raise
    
    @contextmanager
    def get_connection(self, autocommit: bool = False):
        """
        Context manager para obtener conexión del pool.
        Maneja automáticamente commit/rollback y liberación de conexión.
        
        Args:
            autocommit: Si True, ejecuta en modo autocommit
        """
        conn = None
        try:
            conn = self.connection_pool.getconn()
            if autocommit:
                conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
            yield conn
            if not autocommit:
                conn.commit()
        except Error as e:
            if conn and not autocommit:
                conn.rollback()
            logger.error(f"Error en la base de datos: {e}")
            raise
        finally:
            if conn:
                # Restaurar nivel de aislamiento si se cambió
                if autocommit:
                    conn.set_isolation_level(1)  # READ COMMITTED (default)
                self.connection_pool.putconn(conn)
    
    def execute_query(self, query: str, params: Union[tuple, dict] = None, 
                     fetch_size: int = 2000) -> List[Dict[str, Any]]:
        """
        Ejecuta SELECT y retorna resultados como lista de diccionarios.
        
        Args:
            query: Consulta SQL (usar %s para parámetros posicionales o %(name)s para named)
            params: Parámetros para la consulta (tupla o diccionario)
            fetch_size: Número de registros a traer por lote
        """
        with self.get_connection() as conn:
            # RealDictCursor retorna diccionarios en lugar de tuplas
            cursor = conn.cursor(cursor_factory=extras.RealDictCursor)
            try:
                cursor.execute(query, params or ())
                
                # Para grandes volúmenes, usar fetchmany
                if cursor.rowcount > fetch_size:
                    results = []
                    while True:
                        rows = cursor.fetchmany(fetch_size)
                        if not rows:
                            break
                        results.extend([dict(row) for row in rows])
                    return results
                else:
                    return [dict(row) for row in cursor.fetchall()]
            finally:
                cursor.close()
    
    def execute_single(self, query: str, params: Union[tuple, dict] = None) -> Optional[Dict[str, Any]]:
        """
        Ejecuta consulta que retorna un solo registro.
        """
        with self.get_connection() as conn:
            cursor = conn.cursor(cursor_factory=extras.RealDictCursor)
            try:
                cursor.execute(query, params or ())
                row = cursor.fetchone()
                return dict(row) if row else None
            finally:
                cursor.close()
    
    def execute_write(self, query: str, params: Union[tuple, dict] = None, 
                     return_id: bool = False) -> Union[int, None]:
        """
        Ejecuta INSERT, UPDATE o DELETE.
        
        Args:
            query: Consulta SQL
            params: Parámetros para la consulta
            return_id: Si True, retorna el ID insertado (usar con RETURNING)
        
        Returns:
            ID del registro insertado si return_id=True, sino número de filas afectadas
        """
        with self.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(query, params or ())
                
                if return_id:
                    # Si la query tiene RETURNING, obtener el valor
                    result = cursor.fetchone()
                    return result[0] if result else None
                else:
                    return cursor.rowcount
            finally:
                cursor.close()
    
    def execute_many(self, query: str, params_list: List[Union[tuple, dict]]) -> int:
        """
        Ejecuta múltiples INSERT/UPDATE de forma eficiente.
        Usa execute_batch para mejor rendimiento que executemany.
        """
        if not params_list:
            return 0
        
        with self.get_connection() as conn:
            cursor = conn.cursor()
            try:
                # execute_batch es más eficiente que executemany en PostgreSQL
                extras.execute_batch(cursor, query, params_list, page_size=1000)
                return cursor.rowcount
            finally:
                cursor.close()
    
    def bulk_insert(self, table: str, data: List[Dict[str, Any]], 
                   batch_size: int = 1000, return_ids: bool = False) -> Union[int, List[int]]:
        """
        Inserta múltiples registros usando COPY (más rápido) o INSERT masivo.
        
        Args:
            table: Nombre de la tabla
            data: Lista de diccionarios con los datos
            batch_size: Tamaño de cada lote
            return_ids: Si True, retorna lista de IDs insertados
        
        Returns:
            Número de filas insertadas o lista de IDs si return_ids=True
        """
        if not data:
            return 0 if not return_ids else []
        
        columns = list(data[0].keys())
        column_names = ', '.join([f'"{col}"' for col in columns])
        placeholders = ', '.join([f'%({col})s' for col in columns])
        
        if return_ids:
            query = f"""
                INSERT INTO "{table}" ({column_names}) 
                VALUES ({placeholders})
                RETURNING id
            """
            all_ids = []
            
            for i in range(0, len(data), batch_size):
                batch = data[i:i + batch_size]
                with self.get_connection() as conn:
                    cursor = conn.cursor()
                    try:
                        extras.execute_batch(cursor, query, batch, page_size=batch_size)
                        all_ids.extend([row[0] for row in cursor.fetchall()])
                    finally:
                        cursor.close()
                logger.info(f"Insertados {len(batch)} registros (Total: {len(all_ids)})")
            
            return all_ids
        else:
            query = f'INSERT INTO "{table}" ({column_names}) VALUES ({placeholders})'
            total_inserted = 0
            
            for i in range(0, len(data), batch_size):
                batch = data[i:i + batch_size]
                total_inserted += self.execute_many(query, batch)
                logger.info(f"Insertados {len(batch)} registros (Total: {total_inserted})")
            
            return total_inserted
    
    def bulk_insert_copy(self, table: str, data: List[Dict[str, Any]]) -> int:
        """
        Inserta usando COPY FROM - el método MÁS RÁPIDO para inserts masivos.
        Ideal para miles o millones de registros.
        
        NOTA: No retorna IDs insertados.
        """
        if not data:
            return 0
        
        from io import StringIO
        
        columns = list(data[0].keys())
        column_names = ', '.join([f'"{col}"' for col in columns])
        
        # Crear buffer CSV en memoria
        buffer = StringIO()
        for row in data:
            line = '\t'.join([str(row.get(col, '\\N')) for col in columns])
            buffer.write(line + '\n')
        
        buffer.seek(0)
        
        with self.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.copy_from(
                    buffer, 
                    table, 
                    columns=columns,
                    sep='\t',
                    null='\\N'
                )
                rowcount = cursor.rowcount
                logger.info(f"Insertados {rowcount} registros usando COPY")
                return rowcount
            finally:
                cursor.close()
                buffer.close()
    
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
    
    def call_function(self, function_name: str, params: tuple = None) -> Any:
        """
        Llama una función de PostgreSQL.
        
        Example:
            result = db.call_function('calcular_salario_anual', (empleado_id,))
        """
        placeholders = ', '.join(['%s' for _ in (params or [])])
        query = f"SELECT {function_name}({placeholders})"
        result = self.execute_single(query, params)
        return list(result.values())[0] if result else None
    
    def table_exists(self, table_name: str, schema: str = 'public') -> bool:
        """Verifica si una tabla existe"""
        query = """
            SELECT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE table_schema = %s 
                AND table_name = %s
            )
        """
        result = self.execute_single(query, (schema, table_name))
        return result['exists'] if result else False
    
    def get_table_structure(self, table_name: str, schema: str = 'public') -> List[Dict[str, Any]]:
        """Obtiene la estructura de una tabla"""
        query = """
            SELECT 
                column_name,
                data_type,
                character_maximum_length,
                is_nullable,
                column_default
            FROM information_schema.columns
            WHERE table_schema = %s 
            AND table_name = %s
            ORDER BY ordinal_position
        """
        return self.execute_query(query, (schema, table_name))
    
    def vacuum_analyze(self, table_name: str = None):
        """
        Ejecuta VACUUM ANALYZE para optimizar rendimiento.
        Si no se especifica tabla, se ejecuta en toda la base de datos.
        """
        query = f"VACUUM ANALYZE {table_name}" if table_name else "VACUUM ANALYZE"
        with self.get_connection(autocommit=True) as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(query)
                logger.info(f"VACUUM ANALYZE ejecutado exitosamente")
            finally:
                cursor.close()
    
    def create_index(self, table: str, columns: List[str], 
                    unique: bool = False, method: str = 'btree'):
        """
        Crea un índice para optimizar consultas.
        
        Args:
            table: Nombre de la tabla
            columns: Lista de columnas
            unique: Si es índice único
            method: Método de índice (btree, hash, gin, gist)
        """
        index_name = f"idx_{table}_{'_'.join(columns)}"
        unique_str = "UNIQUE" if unique else ""
        columns_str = ', '.join([f'"{col}"' for col in columns])
        query = f"""
            CREATE {unique_str} INDEX IF NOT EXISTS {index_name} 
            ON "{table}" USING {method} ({columns_str})
        """
        
        with self.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(query)
                logger.info(f"Índice creado: {index_name} ({method})")
            finally:
                cursor.close()
    
    def close_all_connections(self):
        """Cierra todas las conexiones del pool"""
        if self.connection_pool:
            self.connection_pool.closeall()
            logger.info("Todas las conexiones cerradas")


# ===== EJEMPLO DE USO =====

if __name__ == "__main__":
    # Configuración de la base de datos
    db = PostgreSQLDatabase(
        host="localhost",
        user="postgres",
        password="123456",  # Cambiar por tu password
        database="planilla",
        port=5432,
        min_conn=2,
        max_conn=10
    )
    
    # Crear tabla de ejemplo
    create_table_query = """
        CREATE TABLE IF NOT EXISTS empleados (
            id SERIAL PRIMARY KEY,
            nombre VARCHAR(100) NOT NULL,
            apellido VARCHAR(100) NOT NULL,
            cargo VARCHAR(50),
            salario NUMERIC(10,2),
            departamento VARCHAR(50),
            fecha_ingreso DATE,
            activo BOOLEAN DEFAULT TRUE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """
    
    db.execute_write(create_table_query)
    print("Tabla 'empleados' creada/verificada")
    
    # Crear trigger para updated_at
    trigger_function = """
        CREATE OR REPLACE FUNCTION update_updated_at_column()
        RETURNS TRIGGER AS $$
        BEGIN
            NEW.updated_at = CURRENT_TIMESTAMP;
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
    """
    
    trigger_create = """
        DROP TRIGGER IF EXISTS set_updated_at ON empleados;
        CREATE TRIGGER set_updated_at
        BEFORE UPDATE ON empleados
        FOR EACH ROW
        EXECUTE FUNCTION update_updated_at_column();
    """
    
    db.execute_write(trigger_function)
    db.execute_write(trigger_create)
    print("Trigger para updated_at configurado")
    
    # Crear índices
    db.create_index("empleados", ["departamento"])
    db.create_index("empleados", ["activo"])
    db.create_index("empleados", ["apellido", "nombre"])
    
    # INSERT con RETURNING (obtener ID insertado)
    insert_query = """
        INSERT INTO empleados 
        (nombre, apellido, cargo, salario, departamento, fecha_ingreso) 
        VALUES (%s, %s, %s, %s, %s, %s)
        RETURNING id
    """
    
    insert_id = db.execute_write(
        insert_query,
        ("Juan", "Pérez", "Gerente", 5500.00, "Administración", "2024-01-15"),
        return_id=True
    )
    print(f"\nEmpleado insertado con ID: {insert_id}")
    
    # INSERT con parámetros nombrados (más legible)
    insert_query_named = """
        INSERT INTO empleados 
        (nombre, apellido, cargo, salario, departamento, fecha_ingreso) 
        VALUES (%(nombre)s, %(apellido)s, %(cargo)s, %(salario)s, %(departamento)s, %(fecha_ingreso)s)
        RETURNING id
    """
    
    insert_id2 = db.execute_write(
        insert_query_named,
        {
            "nombre": "Laura",
            "apellido": "Sánchez",
            "cargo": "Directora",
            "salario": 6500.00,
            "departamento": "Operaciones",
            "fecha_ingreso": "2023-06-01"
        },
        return_id=True
    )
    print(f"Empleado insertado con ID: {insert_id2}")
    
    # INSERT masivo (método 1: execute_batch - bueno para miles de registros)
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
        },
        {
            "nombre": "Sofía",
            "apellido": "Fernández",
            "cargo": "Diseñadora",
            "salario": 3200.00,
            "departamento": "Marketing",
            "fecha_ingreso": "2024-02-20"
        }
    ]
    
    print("\n=== Insertando empleados (método execute_batch) ===")
    filas_insertadas = db.bulk_insert("empleados", empleados_nuevos)
    print(f"Insertados {filas_insertadas} empleados")
    
    # INSERT masivo con IDs retornados
    print("\n=== Insertando empleados con IDs retornados ===")
    mas_empleados = [
        {
            "nombre": "Diego",
            "apellido": "Ramírez",
            "cargo": "Asistente",
            "salario": 2500.00,
            "departamento": "Administración",
            "fecha_ingreso": "2024-03-01"
        },
        {
            "nombre": "Valentina",
            "apellido": "Torres",
            "cargo": "Analista Jr",
            "salario": 2800.00,
            "departamento": "TI",
            "fecha_ingreso": "2024-03-15"
        }
    ]
    
    ids_insertados = db.bulk_insert("empleados", mas_empleados, return_ids=True)
    print(f"IDs insertados: {ids_insertados}")
    
    # SELECT con parámetros nombrados
    empleados_ti = db.execute_query(
        """SELECT id, nombre, apellido, cargo, salario, departamento 
           FROM empleados 
           WHERE departamento = %(dept)s AND activo = %(activo)s 
           ORDER BY salario DESC""",
        {"dept": "TI", "activo": True}
    )
    
    print("\n=== Empleados de TI ===")
    for emp in empleados_ti:
        print(f"ID: {emp['id']} - {emp['nombre']} {emp['apellido']} - "
              f"{emp['cargo']} - ${emp['salario']:,.2f}")
    
    # SELECT con agregaciones
    stats_por_depto = db.execute_query(
        """SELECT 
               departamento,
               COUNT(*) as total_empleados,
               AVG(salario) as salario_promedio,
               MIN(salario) as salario_minimo,
               MAX(salario) as salario_maximo,
               SUM(salario) as total_nomina
           FROM empleados 
           WHERE activo = TRUE
           GROUP BY departamento
           ORDER BY salario_promedio DESC"""
    )
    
    print("\n=== Estadísticas por Departamento ===")
    for stat in stats_por_depto:
        print(f"\nDepartamento: {stat['departamento']}")
        print(f"  Empleados: {stat['total_empleados']}")
        print(f"  Salario promedio: ${float(stat['salario_promedio']):,.2f}")
        print(f"  Salario mínimo: ${float(stat['salario_minimo']):,.2f}")
        print(f"  Salario máximo: ${float(stat['salario_maximo']):,.2f}")
        print(f"  Total nómina: ${float(stat['total_nomina']):,.2f}")
    
    # UPDATE con RETURNING
    update_query = """
        UPDATE empleados 
        SET salario = salario * 1.10 
        WHERE departamento = %s AND activo = TRUE
        RETURNING id, nombre, apellido, salario
    """
    
    print("\n=== Aumentando salarios de TI en 10% ===")
    with db.get_connection() as conn:
        cursor = conn.cursor(cursor_factory=extras.RealDictCursor)
        cursor.execute(update_query, ("TI",))
        empleados_actualizados = cursor.fetchall()
        cursor.close()
    
    for emp in empleados_actualizados:
        print(f"{emp['nombre']} {emp['apellido']}: ${float(emp['salario']):,.2f}")
    
    # Transacción compleja
    print("\n=== Ejecutando transacción ===")
    try:
        queries = [
            (
                "UPDATE empleados SET salario = salario + %s WHERE id = %s",
                (500, insert_id)
            ),
            (
                """INSERT INTO empleados 
                   (nombre, apellido, cargo, salario, departamento, fecha_ingreso) 
                   VALUES (%s, %s, %s, %s, %s, %s)""",
                ("Roberto", "Gómez", "Consultor", 4500.00, "Finanzas", "2024-04-01")
            )
        ]
        db.execute_transaction(queries)
        print("Transacción completada exitosamente")
    except Exception as e:
        print(f"Error en transacción: {e}")
    
    # Búsqueda con ILIKE (case-insensitive en PostgreSQL)
    empleados_busqueda = db.execute_query(
        """SELECT nombre, apellido, cargo, departamento
           FROM empleados 
           WHERE nombre ILIKE %s OR apellido ILIKE %s
           ORDER BY apellido, nombre""",
        ("%ar%", "%ar%")
    )
    
    print(f"\n=== Empleados con 'ar' en nombre o apellido ===")
    for emp in empleados_busqueda:
        print(f"- {emp['nombre']} {emp['apellido']} ({emp['cargo']}) - {emp['departamento']}")
    
    # Búsqueda con ARRAY (característica específica de PostgreSQL)
    departamentos_buscar = ["TI", "Finanzas", "Marketing"]
    empleados_varios_deptos = db.execute_query(
        """SELECT nombre, apellido, departamento, salario
           FROM empleados 
           WHERE departamento = ANY(%s)
           ORDER BY departamento, salario DESC""",
        (departamentos_buscar,)
    )
    
    print(f"\n=== Empleados de TI, Finanzas y Marketing ===")
    depto_actual = None
    for emp in empleados_varios_deptos:
        if emp['departamento'] != depto_actual:
            depto_actual = emp['departamento']
            print(f"\n{depto_actual}:")
        print(f"  - {emp['nombre']} {emp['apellido']}: ${float(emp['salario']):,.2f}")
    
    # Verificar estructura de tabla
    if db.table_exists("empleados"):
        estructura = db.get_table_structure("empleados")
        print("\n=== Estructura de la tabla empleados ===")
        for columna in estructura:
            nullable = "NULL" if columna['is_nullable'] == 'YES' else "NOT NULL"
            max_len = f"({columna['character_maximum_length']})" if columna['character_maximum_length'] else ""
            default = f" DEFAULT {columna['column_default']}" if columna['column_default'] else ""
            print(f"{columna['column_name']}: {columna['data_type']}{max_len} {nullable}{default}")
    
    # Consulta con CTE (Common Table Expression) - característica avanzada de PostgreSQL
    query_cte = """
        WITH salarios_por_depto AS (
            SELECT 
                departamento,
                AVG(salario) as salario_promedio
            FROM empleados
            WHERE activo = TRUE
            GROUP BY departamento
        )
        SELECT 
            e.nombre,
            e.apellido,
            e.departamento,
            e.salario,
            spd.salario_promedio,
            ROUND((e.salario / spd.salario_promedio - 1) * 100, 2) as diferencia_porcentual
        FROM empleados e
        JOIN salarios_por_depto spd ON e.departamento = spd.departamento
        WHERE e.activo = TRUE
        ORDER BY e.departamento, e.salario DESC
    """
    
    resultados_cte = db.execute_query(query_cte)
    
    print("\n=== Comparación de salarios con promedio departamental ===")
    depto_actual = None
    for row in resultados_cte:
        if row['departamento'] != depto_actual:
            depto_actual = row['departamento']
            print(f"\n{depto_actual} (Promedio: ${float(row['salario_promedio']):,.2f}):")
        
        signo = "+" if float(row['diferencia_porcentual']) > 0 else ""
        print(f"  {row['nombre']} {row['apellido']}: ${float(row['salario']):,.2f} "
              f"({signo}{float(row['diferencia_porcentual'])}%)")
    
    # Optimizar la tabla
    print("\n=== Optimizando tabla ===")
    db.vacuum_analyze("empleados")
    
    # Al finalizar, cerrar todas las conexiones
    # db.close_all_connections()