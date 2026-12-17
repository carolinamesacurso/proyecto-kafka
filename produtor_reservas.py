"""Produtor de la tarea de kafka: envía a al topic reservas mensajes.

Cada mensaxe é un acceso en JSON; a clave é a porta. Mensaxes coa mesma clave
van sempre á mesma partición.

    docker compose run --rm app produtor_accesos.py --por-segundo 5
"""
import argparse
import json
import os
import random
import time
from datetime import datetime, timedelta

from confluent_kafka import Producer

#Caminos y precios de ejemplo para las reservas
CAMINOS = ["Francés", "Portugués", "Norte", "Primitivo", "Inglés", "Fisterra"]
PREZOS = [0, 8, 10, 12, 15, 18]

p = argparse.ArgumentParser()
p.add_argument("--topic", default="reservas")
p.add_argument("--por-segundo", type=float, default=5)
p.add_argument("--total", type=int, default=0, help="0 = sen fin (Ctrl+C para parar)")
a = p.parse_args()

produtor = Producer({"bootstrap.servers": os.environ.get("KAFKA", "kafka:9092")})


def entregada(erro, msx):
    """Kafka chama aquí cando confirma (ou non) cada mensaxe."""
    if erro:
        print("ERRO:", erro)
    else:
        print(f"  → partición {msx.partition()} offset {msx.offset()}  {msx.key().decode()}")


n = 0
try:
    while a.total == 0 or n < a.total:
        n += 1
        reserva = {
            "reserva_id": n,
            "data_hora": datetime.now().isoformat(timespec="seconds"), #momento envío del mensaje
            "noite": (datetime.now().date() + timedelta(days=random.randint(1, 60))).isoformat(), #noite de reserva entre hoy y 60 días
            "albergue_id": random.randint(1, 400),
            "camino": random.choice(CAMINOS),
            "prezo": random.choice(PREZOS)
        }
        produtor.produce(
            a.topic,
            key=reserva["camino"], #clave del mensaje, para que los mensajes con la misma clave vayan a la misma partición
            value=json.dumps(reserva),
            callback=entregada
        )
        produtor.poll(0)
        time.sleep(1 / a.por_segundo) #pausa entre envíos

except KeyboardInterrupt:
    pass
finally:
    produtor.flush() #kafka confirme los mensajes pendientes antes de parar
    print(f"{n} reservas enviadas")
