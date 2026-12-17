
import argparse
import json
import os
from collections import Counter

from confluent_kafka import Consumer

p = argparse.ArgumentParser()
p.add_argument("--topic", default="reservas")
p.add_argument("--grupo", default="panel")
a = p.parse_args()

consumidor = Consumer({
    "bootstrap.servers": os.environ.get("KAFKA", "kafka:9092"),
    "group.id": a.grupo,
    "auto.offset.reset": "earliest"
})


def asignadas(cons, particions):
    print("Particións asignadas:", [x.partition for x in particions])


consumidor.subscribe([a.topic], on_assign=asignadas)

contas = Counter()
ingresos = Counter()
total = 0

try:
    while True:
        msx = consumidor.poll(1.0)

        if msx is None:
            continue
        if msx.error():
            print("ERRO:", msx.error())
            continue

        reserva = json.loads(msx.value())

        camino = reserva["camino"]
        prezo = reserva["prezo"]

        contas[camino] += 1
        ingresos[camino] += prezo
        total += 1

        if total % 10 == 0:
            print(f"\n--- RESUMO DE {total} RESERVAS ---")
            for camino in sorted(contas):
                print(f"{camino:<12} Reservas: {contas[camino]:<4} Ingresos: {ingresos[camino]} €")
            print("-------------------------------\n")

except KeyboardInterrupt:
    pass
finally:
    consumidor.close()
