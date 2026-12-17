
import argparse
import json
import os
from collections import Counter

from confluent_kafka import Consumer

p = argparse.ArgumentParser()
p.add_argument("--topic", default="reservas") #Argumentos para poder pasar al ejecutar script, como el topic de kafka y el grupo de consumidores
p.add_argument("--grupo", default="panel")
a = p.parse_args()

consumidor = Consumer({ #configuramos consumidor de kafka con el topic y grupo de consumidores
    "bootstrap.servers": os.environ.get("KAFKA", "kafka:9092"),
    "group.id": a.grupo,
    "auto.offset.reset": "earliest"
})


def asignadas(cons, particions): #mostramos particiones asignadas al consumidor
    print("Particións asignadas:", [x.partition for x in particions])


consumidor.subscribe([a.topic], on_assign=asignadas)

contas = Counter() #contador de reservas por camino
ingresos = Counter() #contador de ingresos por camino
total = 0

try:
    while True:
        msx = consumidor.poll(1.0)

        if msx is None:
            continue
        if msx.error():
            print("ERRO:", msx.error())
            continue

        reserva = json.loads(msx.value()) #convertimos mensaje de json a diccionario

        camino = reserva["camino"] # guardamos el camino y el precio de la reserva para contabilizar
        prezo = reserva["prezo"]

        contas[camino] += 1 #actualizamos contadores de reservas e ingresos
        ingresos[camino] += prezo
        total += 1

        if total % 10 == 0: #cada 10 reservas un resumen
            print(f"\n--- RESUMO DE {total} RESERVAS ---")
            for camino in sorted(contas): #mostramos el resumen de reservas e ingresos por camino
                print(f"{camino:<12} Reservas: {contas[camino]:<4} Ingresos: {ingresos[camino]} €")
            print("-------------------------------\n")

except KeyboardInterrupt: #detener consumidor con Ctrl+C
    pass
finally:
    consumidor.close()
