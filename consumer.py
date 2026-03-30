from kafka import KafkaConsumer
import json
import psycopg2
from psycopg2 import Error
from dotenv import load_dotenv
import os

load_dotenv()

HOST = os.getenv('POSTGRES_HOST')
PORT = os.getenv('POSTGRES_PORT')
DATABASE = os.getenv('POSTGRES_DB')
USER = os.getenv('POSTGRES_USER')
PASSWORD = os.getenv('POSTGRES_PASSWORD')


# Configuración de conexion a postgres
DB_CONFIG= {
    'host': HOST,
    'port': PORT,
    'database': DATABASE,
    'user': USER,
    'password': PASSWORD
}

# Configuracion del consumidor de Kafka
consumer = KafkaConsumer(
    'sensor_data',
    bootstrap_servers=['localhost:29092'],
    auto_offset_reset = 'latest',# Hace que se comience desde el mensaje mas reciente
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# Conectar a Postgres
def connect_to_postgres():
    try:
        connection = psycopg2.connect(**DB_CONFIG)
        return connection
    except Error as e:
        print(f"Error al conectar a PostgreSQL: {e}")
        return None

# Insertar datos en la tabla
def insert_data(connection, data):
    try:
        cursor = connection.cursor()
        query = "INSERT INTO sensor_readings (sensor_id, temperature, humidity) VALUES (%s, %s, %s)"
        values = (data['sensor_id'], data['temperature'], data['humidity'])
        cursor.execute(query, values)
        connection.commit()
        print("Datos insertados correctamente")
    except Error as e:
        print(f"Error al insertar datos: {e}")
        connection.rollback()

def main():
    print("Consumiendo datos de Kafka")
    connection = connect_to_postgres()
    if not connection:
        return
    try:
        for message in consumer:
            data = message.value
            insert_data(connection, data)
    except KeyboardInterrupt:
        print("Programa interrumpido por el usuario")
    finally:
        consumer.close()
        connection.close()

if __name__ == "__main__":
    main()

