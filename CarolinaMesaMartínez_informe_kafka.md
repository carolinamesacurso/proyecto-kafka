# Tarea KAFKA Carolina Mesa Martínez

## Apartado 1

* <strong>Leader</strong> podríamos describirlo como líderd e la partición frente a sus seguidores.
* <strong>Replicas</strong> nos indica que broker tiene copia de esa partición , si solo tenemos un broker aparecerá siempre el mismo
* <strong>Isr</strong> corresponde a la cantidad de brokers con réplica sincronizada de esa partición
* Nos encontramos con el mismo <strong>lider</strong> ya que solo hemos creado un único broker , por lo cual utilizamos el mismo lider para las 3 particiones.
```
(.venv) pabilion@LAPTOP-JSKQ1DJ3:~/proyecto-kafka$ $K/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic reservas
Topic: reservas TopicId: sxTrylr0Ty6I5bzljcR-Zw PartitionCount: 3       ReplicationFactor: 1    Configs:
        Topic: reservas Partition: 0    Leader: 1       Replicas: 1     Isr: 1  Elr:    LastKnownElr:
        Topic: reservas Partition: 1    Leader: 1       Replicas: 1     Isr: 1  Elr:    LastKnownElr:
        Topic: reservas Partition: 2    Leader: 1       Replicas: 1     Isr: 1  Elr:    LastKnownElr:
```


## Apartado 2
* El script <strong>productor_reservas.py</strong> genera reservas con datos aletorios para campos como camiño,prezo o noite. Cada reserva se envía a reservas ,utilizando como clave para indicar la partición el campo camiño . Este al final muestra la partición asignada y el offset de cada uno de los elementos enviado a reservas.
* Si , las reservas de un mismo camino van siempre a la misma partición . Esto debido a que como utilizamos como clave el campo <strong>camiño</strong>, las reservas del mismo camino irán a la misma partición (misma clave - misma partición - misma orden)
* <strong>Flush</strong> sirve para esperar que se confirmen todas las reservas enviadas antes de parar el script

```
(.venv) pabilion@LAPTOP-JSKQ1DJ3:~/proyecto-kafka$ docker compose run --rm app produtor_reservas.py --total 30
[+] run 1/1
 ✔ Container e9-kafka-kafka-1 Running                                                                                                                                                                        0.0s
Container e9-kafka-kafka-1 Waiting
Container e9-kafka-kafka-1 Healthy
Container e9-kafka-app-run-11f4bfe5e3fd Creating
Container e9-kafka-app-run-11f4bfe5e3fd Created
  → partición 2 offset 0  Primitivo
  → partición 0 offset 0  Fisterra

  ...

  → partición 2 offset 8  Inglés
  → partición 2 offset 9  Inglés
30 reservas enviadas
```

## Apartado 3

* Captura del consumidor 

![alt text](image-2.png)

* Al parar el consumidor durante por lo menos un minuto observamos que el atraso del grupo es mayor, acumulando 526 (362+164) mensajes pendientes de confirmar.

```
(.venv) pabilion@LAPTOP-JSKQ1DJ3:~/proyecto-kafka$ $K/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group panel

Consumer group 'panel' has no active members.

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
panel           reservas        0          254             616             362             -               -               -
panel           reservas        2          132             296             164             -               -               -
```

* La columna LAG representa la cantidad de mensajes que aún no se pudieron leer por el consumidor

* Al volver a arrancar el consumidor , este continúa donde lo dejó y lee los mensajes que están pendientes , es decir, los mensajes no se eliminan si no que se quedan esperando durante un periodo de tiempo máximo(7 días por defecto)
    * Al volver a realizar --describe confirmamos esto observando el número de mensajes atrasados el cual ha bajado a 11

```
(.venv) pabilion@LAPTOP-JSKQ1DJ3:~/proyecto-kafka$ $K/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group panel

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
panel           reservas        0          1374            1383            9               rdkafka-d6dc9961-7d66-4979-8f23-291b7d43f68b /172.18.0.3     rdkafka
panel           reservas        1          -               0               -               rdkafka-d6dc9961-7d66-4979-8f23-291b7d43f68b /172.18.0.3     rdkafka
panel           reservas        2          720             722             2               rdkafka-d6dc9961-7d66-4979-8f23-291b7d43f68b /172.18.0.3     rdkafka
```


## Apartado 4

* Observamos que al generar dos consumidores del mismo grupo , las particiones se distributen de la siguiente manera. Para el consumidor <strong>878ce2c2</strong> se le han asignado la partición 1 y 2  y para el consumidor <strong>d3c9c08a</strong> se le ha asignado la 2


```
(.venv) pabilion@LAPTOP-JSKQ1DJ3:~/proyecto-kafka$K/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group panel

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
panel           reservas        0          3564            3564            0               rdkafka-878ce2c2-d540-45d5-a042-1aad10db7652 /172.18.0.3     rdkafka
panel           reservas        1          -               0               -               rdkafka-878ce2c2-d540-45d5-a042-1aad10db7652 /172.18.0.3     rdkafka
panel           reservas        2          1760            1761            1               rdkafka-d3c9c08a-2495-4e79-9b07-94595ee1ed26 /172.18.0.5     rdkafka
```

* Al cerrar uno de ellos observamos que se realiza la reorganización del número de particiones ,es decir , se ha parado <strong>878ce2c2</strong> y ahora todas las particiones se gestionan con <strong>d3c9c08a</strong>

```
(.venv) pabilion@LAPTOP-JSKQ1DJ3:~/proyecto-kafka$ $K/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group panel

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
panel           reservas        0          3979            3995            16              rdkafka-d3c9c08a-2495-4e79-9b07-94595ee1ed26 /172.18.0.5     rdkafka
panel           reservas        1          -               0               -               rdkafka-d3c9c08a-2495-4e79-9b07-94595ee1ed26 /172.18.0.5     rdkafka
panel           reservas        2          1940            1945            5               rdkafka-d3c9c08a-2495-4e79-9b07-94595ee1ed26 /172.18.0.5     rdkafka
```

* El consumidor del nuevo grupo auditoría recibe los mensajes de reservas , pero este comienza a leer desde el principio , debido a <strong>auto.offset.reset = earliest</strong>

```
(.venv) pabilion@LAPTOP-JSKQ1DJ3:~/proyecto-kafka$ $K/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group auditoria

GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
auditoria       reservas        0          4448            4463            15              rdkafka-593cb4d9-00eb-46a9-a3c5-1da36c35f337 /172.18.0.3     rdkafka
auditoria       reservas        1          -               0               -               rdkafka-593cb4d9-00eb-46a9-a3c5-1da36c35f337 /172.18.0.3     rdkafka
auditoria       reservas        2          2195            2204            9               rdkafka-593cb4d9-00eb-46a9-a3c5-1da36c35f337 /172.18.0.3     rdkafka
```

* Si existen <strong>más consumidores que particiones</strong> a repartir , nos encontramos que los que sobran al no tener una partición , quedán parados .


## Apartado 5

* La <strong>diferencia principal</strong> entre el procesamiento por lotes (E6-E8) es que los documentos ya están almacenados en HDFS y se procesan todos los datos , pero en flujo los mensajes llegan uno a uno continuamnete y se leen en orden.

* Para llevar a kafka sin cambiar la web tenemos dos métodos 
    * Una <strong>extracción incremental</strong> la cual consulta la BD y extrae las que tienen fecha nueva pero no ve los borrados.
    * Mediante <strong>debezium</strong> , que lee el WAL y envía cada cambio
    * La principal <strong>diferencia</strong> sería la forma de captar los cambios y que envía, en la extracción incremental detecta solo las filas nuevas , en CDC utiliza debezium y envía cualquier cambio que se produce .