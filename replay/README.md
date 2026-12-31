# Replaying a synthetic day of payments in Flink 2.4.0

**A replay can reproduce every output and still use the wrong contract 690 times.** This experiment tests event-time correctness and repeatability separately.

## Reproduce

From this directory, verify the recorded results with Python 3.9+ (no dependencies):

```sh
python3 -B verify.py results.csv
```

To run the operators, use JDK 17, Maven 3.9+ and the parent POM on macOS or Linux:

```sh
bash run.sh > local.csv
python3 -B verify.py local.csv
diff -u results.csv local.csv
```

The original runs used local Flink 2.4.0 jars and Groovy 4.0.28 on macOS ARM64. The portable Maven wrapper needs a populated cache or network access. To inspect individual differences use `DETAILS=1 bash run.sh > local.csv 2> trace.log`. Filter stderr for lines beginning with a scenario name to exclude JVM diagnostics. IDs are seconds from midnight UTC. Missing profiles use -1.

## Experiment

One merchant, USD 100 per second for 86,400 seconds, versions 0 through 23. Version h takes effect at hour h, before a payment at exactly that time. Even versions charge 100 basis points and odd ones 120. Each run starts fresh with version 0. The snapshot input retracts the old row and inserts its replacement. The temporal input retains version history as timestamped rows. The latest-value model performs an atomic assignment. Payment order and effective times stay fixed.

| Schedule | Dimension visibility relative to effective time | Payment arrival lag |
| --- | --- | --- |
| live / control | +30 s | 0 |
| fast | 0 | 0 |
| late | 0 | 10 s |
| slow | +60 s | 0 |
| split | retraction +30 s, replacement +35 s on snapshot only | 0 |
| preload | all versions before payment 0 | 0 |

The split schedule deliberately isolates a non-atomic update. Temporal and latest see the new version at +30 s. The harness advances the snapshot watermark past the old version before showing the new one. This is a constructed counterexample, not a measured frequency of connector failures.

## Reading results.csv

- changed compares the output with the live output of the same method, by payment ID. It includes missing profiles.
- wrong_version compares a present profile with floor(payment_second / 3600). Missing results are counted separately.
- net_cents and absolute_cents compare fees to the effective contract. Missing profiles are unpriced. All amounts are synthetic.
- first_changed_id is -1 when the whole run matches live.

[Replay.groovy](Replay.groovy) invokes the actual processElement methods of LateralSnapshotJoinOperator and TemporalRowTimeJoinOperator. It injects single-key map/value state, a collector, an always-true residual join condition and test clocks. The snapshot operator begins in JOIN, bypassing LOAD. Its build watermark is set explicitly. Temporal callbacks fire every minute with a 60-second holdback and a final flush. The code checks missing and duplicate emissions; verify.py separately recomputes aggregate expectations without Flink.

This is a controlled operator test. There is no SQL planner, real state backend, Kafka, checkpoint restore, network or Redis in the recorded CSV. A replay here means reconstructing inputs with new operator instances. No end-to-end throughput or latency conclusions follow. The code uses private fields specific to 2.4.0.

## Optional Redis integration check

```sh
docker compose up --abort-on-container-exit --exit-code-from check
docker compose down
```

This separate check uses a disposable Redis instance, one ordered connection and pipelined commands. It compares GET values with the model. It does not run Flink Async I/O or simulate concurrent writers. Docker was unavailable for the published run. No live Redis results are claimed.

## Sources

- [Flink 2.4 join reference](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/sql/reference/queries/joins/)
- [Release limitations](https://flink.apache.org/2026/12/22/apache-flink-2.4.0-release-announcement/#known-limitations)
- [FLINK-41968](https://issues.apache.org/jira/browse/FLINK-41968)
- [Redis GET](https://redis.io/docs/latest/commands/get/)

AI assistance: OpenAI Codex prepared the synthetic fixture, ran the Flink operators and cross-checked the aggregate results. No customer or employer data was used.
