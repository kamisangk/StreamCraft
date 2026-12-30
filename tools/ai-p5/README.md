# Local running replacement probe

Run this only with an isolated Kafka broker and an empty disposable MySQL database on loopback. The probe creates and drops a random table and two random single-partition topics. It uses plaintext loopback connections, a temporary SQLite database, a fresh administrator, temporary file storage, one local Flink 2.2.0 MiniCluster and parallelism one. The distribution must be trusted. Use Linux with JDK 17 on PATH and Python 3 with confluent-kafka, pymysql and cryptography installed. Keep Python assertions enabled.

Set these environment variables before running the probe.

| Variable | Value |
| --- | --- |
| P5_KAFKA | 127.0.0.1 and the plaintext broker port, for example 127.0.0.1:9092. Permit topic creation, deletion, read, write and consumer group offset access. |
| P5_MYSQL_PORT | Local MySQL TCP port |
| P5_MYSQL_DATABASE | Existing disposable database |
| P5_MYSQL_USER and P5_MYSQL_PASSWORD | Disposable account with CREATE, DROP, INSERT and SELECT on that database |
| P5_RESTART_BROKER | Optional absolute path to a trusted executable. It receives no arguments, restarts the isolated broker with the same storage and returns successfully once it is accepting requests. Omit it to skip the restart check. |

From the repository root, build and unpack the binary distribution into a fresh directory. Pass the unpacked directory containing libs and flink-libs.

~~~sh
mvn -B -ntp clean package
python3 -u tools/ai-p5/verify.py /path/to/unpacked/streamcraft
~~~

The probe launches the packaged Service and uses the deployment review and confirmation endpoints. Service starts the packaged Core process. ProbeCluster runs Flink from the shaded Core JAR. That makes the Kafka connector visible to the parent classloader, so this test cluster also resolves org.apache.kafka from the parent to keep serializers and interfaces together. This setting is local to the probe.

## Reading the results

- A run begins at amount >= 100. A parallelism change and missing savepoint directory must both fail before the old job stops.
- A replacement raises the threshold to 200. A separately confirmed rollback publishes 100 as revision 3. The probe sends numbered records while jobs change over, checks prior FINISHED, compares Flink's restored path with the saved location and requires a single running JobID. Reported durations measure confirmation through observed startup, including polling.
- After the next stop request is recorded, the probe removes its temporary symlink to Core. The distribution stays intact. The post-stop preflight must reach RECOVERY_REQUIRED with a readable savepoint and no new writer. The probe restores the symlink and confirms a new recovery plan using that same savepoint. Ambiguous results fail the probe without another submission.
- PASS requires committed source offsets 3, 6, 9, 12 and 15, exact MySQL IDs, exact Kafka IDs and matching Kafka end offsets. The final totals are eight matched rows and seven rejected messages. The MySQL table has no primary key so a repeated insert stays visible. The optional broker restart occurs between offsets 6 and 9 and prints a separate confirmation.

The probe checks a specific local handover. Both outputs can replay on failure, and they commit independently. Rollback affects future processing and leaves earlier writes intact. The probe does not establish shared filesystem access or classloader behavior on other clusters.
