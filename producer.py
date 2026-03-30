from kafka import KafkaProducer
from faker import Faker
import json
import time
import random

# Inicializar Faker
fake = Faker()

# Configuración del productor Kafka
producer = KafkaProducer(
    bootstrap_servers=['localhost:29092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Generar datos ficticios con Faker
def generate_sensor_data():
    return {
        'sensor_id': fake.uuid4(),
        'temperature': round(random.uniform(15.0, 35.0), 2), # Temperatura entre 15 y 35 grados
        'humidity': round(random.uniform(30.0, 90.0), 2), # Humedad entre 30 y 90 porciento
    }

def main():
    topic = 'sensor_data'
    print(f"Enviando datos al topico {topic}")
    try:
        while True:
            data = generate_sensor_data()
            producer.send(topic, value=data)
            print(f"Enviando: {data}")
            producer.flush() # Asegurar que los mensajes se envien
            time.sleep(5) # Esperar 5 segundos antes de enviar el siguiente
    except KeyboardInterrupt:
        print("Programa interrumpido por el usuario")
    finally:
        producer.close()

if __name__ == "__main__":
    main()


