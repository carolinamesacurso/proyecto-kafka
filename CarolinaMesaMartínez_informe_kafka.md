# Tarea KAFKA Carolina Mesa Martínez

## Apartado 1

* <strong>Leader</strong> podríamos describirlo como líderd e la partición frente a sus seguidores.
* <strong>Replicas</strong> nos indica que broker tiene copia de esa partición , si solo tenemos un broker aparecerá siempre el mismo
* <strong>Isr</strong> corresponde a la cantidad de brokers con réplica sincronizada de esa partición
* Nos encontramos con el mismo <strong>lider</strong> ya que solo hemos creado un único broker , por lo cual utilizamos el mismo lider para las 3 particiones.
```
(.venv) pabilion@LAPTOP-JSKQ1DJ3:~/proyecto-kafka$ $K/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic reservas
Topic: reservas TopicId: 78j9_YMfTSat5VTcfL7xOg PartitionCount: 3       ReplicationFactor: 1    Configs:
        Topic: reservas Partition: 0    Leader: 1       Replicas: 1     Isr: 1  Elr:    LastKnownElr:
        Topic: reservas Partition: 1    Leader: 1       Replicas: 1     Isr: 1  Elr:    LastKnownElr:
        Topic: reservas Partition: 2    Leader: 1       Replicas: 1     Isr: 1  Elr:    LastKnownElr:
```


## Apartado 2
* El script <strong>productor_reservas.py</strong> genera reservas con datos aletorios para campos como camiño,prezo o noite. Cada reserva se envía a reservas ,utilizando como clave para indicar la partición el campo camiño . Este al final muestra la partición asignada y el offset de cada uno de los elementos enviado a reservas.
* Si , las reservas de un mismo camino van siempre a la misma partición . Esto debido a que como utilizamos como clave el campo <strong>camiño</strong>, las reservas del mismo camino irán a la misma partición (misma clave - misma partición - misma orden)
* <strong>Flush</strong> sirve para esperar que se confirmen todas las reservas enviadas antes de parar el script

## Apartado 3

* Captura del consumidor 

![alt text](image.png)

* Al parar el consumidor durante por lo menos un minuto observamos que el atraso del grupo es mayor, acumulando 1687 mensajes pendientes de confirmar.

```
(.venv) pabilion@LAPTOP-JSKQ1DJ3:~/proyecto-kafka$ $K/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group panel

Consumer group 'panel' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
panel           reservas        0          1155            2282            1127            -               -               -
panel           reservas        2          562             1122            560             -               -               -(.ve(((.(.ve(.(.v(.(.(.(((((((((((((((.venv) pabilion@LAPTOP-JSKQ1DJ3:~/proyecto-kafk
```

* La columna LAG representa la cantidad de mensajes que aún no se pudieron leer por el consumidor
* Al volver a arrancar el consumidor , este continúa donde lo dejó y lee los mensajes que están pendientes , es decir, los mensajes no se eliminan si no que se quedan esperando durante un periodo de tiempo máximo(7 días por defecto)

```

```
## Apartado 4

* Observamos que al generar dos consumidores del mismo grupo , las particiones se distributen de la siguiente manera. Para el consumidor <strong>71e27dea</strong> se le han asignado la partición 1 y 2  y para el consumidor <strong>f39aeed6</strong> se le ha asignado la 2


```
(.venv) pabilion@LAPTOP-JSKQ1DJ3:~/proyecto-kafka$ $K/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group panel

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
panel           reservas        0          5736            5747            11              rdkafka-71e27dea-efea-401e-872f-a7d5468d8cdc /172.18.0.3     rdkafka
panel           reservas        1          -               0               -               rdkafka-71e27dea-efea-401e-872f-a7d5468d8cdc /172.18.0.3     rdkafka
panel           reservas        2          2942            2942            0               rdkafka-f39aeed6-62c7-4c8f-9a24-2942a42771ad /172.18.0.5     rdkafka
```

* Al cerrar uno de ellos observamos que se realiza la reorganización del número de particiones ,es decir , se ha parado <strong>71e27dea</strong> y ahora todas las particiones se gestionan con <strong>f39aeed6</strong>

```
(.venv) pabilion@LAPTOP-JSKQ1DJ3:~/proyecto-kafka$ $K/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group panel

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
panel           reservas        0          7768            7780            12              rdkafka-f39aeed6-62c7-4c8f-9a24-2942a42771ad /172.18.0.5     rdkafka
panel           reservas        1          -               0               -               rdkafka-f39aeed6-62c7-4c8f-9a24-2942a42771ad /172.18.0.5     rdkafka
panel           reservas        2          3987            3990            3               rdkafka-f39aeed6-62c7-4c8f-9a24-2942a42771ad /172.18.0.5     rdkafka
```

* El consumidor del nuevo grupo auditoría recibe los mensajes de reservas , pero este comienza a leer desde el principio , debido a <strong>auto.offset.reset = earliest</strong>

```
(.venv) pabilion@LAPTOP-JSKQ1DJ3:~/proyecto-kafka$ $K/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group auditoria

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
auditoria       reservas        0          9152            9154            2               rdkafka-69de3379-9037-413f-a6c4-e12a2cb9a3f5 /172.18.0.3     rdkafka
auditoria       reservas        1          -               0               -               rdkafka-69de3379-9037-413f-a6c4-e12a2cb9a3f5 /172.18.0.3     rdkafka
auditoria       reservas        2          4696            4697            1               rdkafka-69de3379-9037-413f-a6c4-e12a2cb9a3f5 /172.18.0.3     rdkafka
```

* Si existen <strong>más consumidores que particiones</strong> a repartir , nos encontramos que los que sobran al no tener una partición , quedán parados .


## Apartado 5

* La <strong>diferencia principal</strong> entre el procesamiento por lotes (E6-E8) es que los documentos ya están almacenados en HDFS y se procesan todos los datos , pero en flujo los mensajes llegan uno a uno continuamnete y se leen en orden.

* Para llevar a kafka sin cambiar la web tenemos dos métodos 
    * Una <strong>extracción incremental</strong> la cual consulta la BD y extrae las que tienen fecha nueva pero no ve los borrados.
    * Mediante <strong>debezium</strong> , que lee el WAL y envía cada cambio
    * La principal <strong>diferencia</strong> sería la forma de captar los cambios y que envía, en la extracción incremental detecta solo las filas nuevas , en CDC utiliza debezium y envía cualquier cambio que se produce .