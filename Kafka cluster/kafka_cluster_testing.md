# Kafka Cluster Testing
## before strating insure that the dataset is in the root 
## 1. Start the cluster

Run in PowerShell from the project directory:

``` powershell
docker compose up -d
docker compose ps
```

Open Kafka UI: http://localhost:8080

## 2. Create the topic

Open a shell in a Kafka container:

``` powershell
docker exec -it kafka-1 bash -c "kafka-topics --bootstrap-server kafka-1:9092 --create --topic sensor-telemetry --partitions 3 --replication-factor 2"
```

## 3. Inspect partitions, leaders and replicas

``` bash
docker exec -it kafka-1 bash -c "kafka-topics --bootstrap-server kafka-1:9092 --describe --topic sensor-telemetry"
```

Check the output fields:

-   `Leader`: broker currently leading the partition.
-   `Replicas`: brokers assigned copies of the partition.
-   `Isr`: replicas currently in sync.

In Kafka UI, open **Topics → sensor-telemetry → Partitions** to inspect
the same information.

## 4. Inspect KRaft metadata

Check controller quorum status:

``` bash
kafka-metadata-quorum --bootstrap-server kafka-1:9092 describe --status
```

Check metadata replication:

``` bash
kafka-metadata-quorum --bootstrap-server kafka-1:9092 describe --replication
```

Look at `LeaderId`, `CurrentVoters`, `HighWatermark` and `LeaderEpoch`.

With 3 controller voters, a majority requires 2 voters. The cluster can
therefore tolerate 1 controller failure.

## 5. Chaos Engineering test

### Start a producer on kafka-2

In a separate PowerShell window:

``` powershell
docker exec -it kafka-2 bash
```

Then:

``` bash
kafka-console-producer \--bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 \--topic sensor-telemetry
```

Send sample messages:

``` json
{"sensor_id":"S001","temperature":24.5}
{"sensor_id":"S002","temperature":25.1}
{"sensor_id":"S003","temperature":23.8}
```

Keep the producer running.

### Start a consumer on kafka-3

In another PowerShell window:

``` powershell
docker exec -it kafka-3 bash
```

Then:

``` bash
kafka-console-consumer \--bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 \--topic sensor-telemetry \--from-beginning
```

### Stop kafka-1

In a separate PowerShell window:

``` powershell
docker stop kafka-1
```

The producer and consumer remain running because they are inside kafka-2
and kafka-3.

Inspect the topic and quorum through kafka-2:

``` powershell
docker exec -it kafka-2 bash
```

``` bash
kafka-topics --bootstrap-server kafka-2:9092 \--describe --topic sensor-telemetry

kafka-metadata-quorum --bootstrap-server kafka-2:9092 \describe --status
```

Observe:

-   Whether partition leaders change.
-   Whether ISR membership changes.
-   Whether messages continue to be produced and consumed.

A partition whose leader fails can elect an eligible in-sync replica.
With two of three controller voters still available, the KRaft quorum
can continue.

### Restore kafka-1

``` powershell
docker start kafka-1
```

After it rejoins, inspect the topic again:

``` bash
kafka-topics --bootstrap-server kafka-2:9092 \--describe --topic sensor-telemetry
```

Check that replicas return to the ISR as they catch up.

### move leadership back to kafka-1

``` dash
docker exec -it kafka-1 bash -c "kafka-leader-election --bootstrap-server kafka-1:9092 --election-type preferred --all-topic-partitions"
```


## 6. Test checklist

-   [ ] Start all three Kafka containers.
-   [ ] Create `sensor-telemetry` (3 partitions, replication factor 2).
-   [ ] Inspect leaders, replicas and ISR using the CLI.
-   [ ] Inspect the topic in Kafka UI.
-   [ ] Inspect KRaft quorum status.
-   [ ] Start the producer on kafka-2.
-   [ ] Start the consumer on kafka-3.
-   [ ] Stop kafka-1 and observe the cluster.
-   [ ] Verify message production and consumption.
-   [ ] Restart kafka-1 and verify replica recovery.

## Notes

-   Use the internal broker addresses (`kafka-1:9092`, etc.) from inside
    Docker containers.
-   Do not run the producer inside kafka-1: stopping that container
    would also stop the producer.
-   Your Compose file does not define Kafka data volumes. Avoid
    `docker compose down -v` during this test because it can remove
    persisted Docker volumes if you add them later.
-   Exact partition leaders and replica assignments may differ from
    example outputs.
