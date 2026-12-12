# Installing Kafka on an MM2 host

MM2 does not need a Kafka broker on its own host. It needs only the Apache Kafka **binaries**:
`connect-mirror-maker.sh` runs MM2, and the lag exporter uses `kafka-get-offsets.sh` and
`kafka-console-consumer.sh`. This page installs those binaries and prepares the host.

Tested version: **Kafka 3.9.1** (Scala 2.13) with Java 17 or 21.

## 1. Host requirements

| What | Value | Why |
|---|---|---|
| CPU / RAM | 4 vCPU / 15-16 GB for ~32 tasks | MM2 heap 8 GB (`mm2/systemd/mm2.service.d/heap.conf`) + page cache |
| Disk | 10 GB free | Kafka release ~120 MB, logs |
| OS | any systemd Linux (Amazon Linux 2023, Ubuntu 22.04/24.04, RHEL 9) | the installers write systemd units |
| Java | 11 or newer, **17 recommended** | Java 8 is deprecated in Kafka 3.x and dropped in 4.0; the script requires 11+ |
| python3 | 3.7 or newer | lag exporter, config checks, template rendering |
| Tools | `curl`, `tar`, `sha1sum`, `sha512sum`, `ss`, `timeout` | used by the install scripts |
| Network | the host reaches every broker of BOTH clusters (port 9092/9094/9098) | MM2 reads the source and writes the target |

Install the packages:

```bash
# Amazon Linux 2023 / RHEL
sudo dnf install -y java-17-amazon-corretto-headless python3 curl tar iproute   # RHEL: java-17-openjdk-headless
# Ubuntu / Debian
sudo apt-get update && sudo apt-get install -y openjdk-17-jre-headless python3 curl tar iproute2
```

Check: `java -version` (17.x), `python3 -V`.

## 2. Install the Kafka binaries (script)

```bash
cd mm2-replication
cp inventory/inventory.env.example inventory/inventory.env     # once; then fill it in
# inventory keys used: KAFKA_HOME, KAFKA_VERSION, KAFKA_SCALA_VERSION, KAFKA_SHA512, JAVA_BIN
sudo scripts/install-kafka.sh --dry-run    # shows what it would do
sudo scripts/install-kafka.sh              # downloads from archive.apache.org, checks SHA-512
```

What it does:

1. Checks Java (≥ 11) and the tools.
2. Downloads `kafka_<scala>-<version>.tgz` from `archive.apache.org` and checks it against
   `KAFKA_SHA512` from the inventory. A wrong or damaged file is never installed.
3. Unpacks it to `/opt/kafka_2.13-3.9.1` and points `KAFKA_HOME` (`/opt/kafka`) at it with a
   symlink.
4. Checks that `bin/connect-mirror-maker.sh`, `kafka-get-offsets.sh`, `kafka-console-consumer.sh`
   and `kafka-topics.sh` are there.

No internet on the host: copy the `.tgz` there and run
`sudo scripts/install-kafka.sh --tgz /path/to/kafka_2.13-3.9.1.tgz` (same checksum check).

Safe to re-run: if that version is already unpacked and linked, nothing changes.
If `KAFKA_HOME` is a **real directory** (a Kafka someone installed by hand), the script does not
touch it: it only reports its version.

`scripts/setup-all.sh --role <role> --with-kafka` runs this step first, then MM2 and the exporters.

## 3. Install by hand (same result)

```bash
V=3.9.1 S=2.13
cd /tmp
curl -fLO https://archive.apache.org/dist/kafka/$V/kafka_$S-$V.tgz
curl -fLO https://archive.apache.org/dist/kafka/$V/kafka_$S-$V.tgz.sha512
sha512sum kafka_$S-$V.tgz                 # compare with the .sha512 file (it is split into groups)
sudo tar xzf kafka_$S-$V.tgz -C /opt
sudo ln -sfn kafka_$S-$V /opt/kafka
/opt/kafka/bin/kafka-topics.sh --version  # 3.9.1
```

## 4. Check the connection to both clusters

```bash
K=/opt/kafka/bin
$K/kafka-broker-api-versions.sh --bootstrap-server <source-broker>:9092 | head -3
$K/kafka-broker-api-versions.sh --bootstrap-server <target-broker>:9092 | head -3
$K/kafka-topics.sh --bootstrap-server <source-broker>:9092 --list | head
```

A timeout here is a security group, NACL, route or DNS problem, not an MM2 problem.
For TLS or SASL clusters pass `--command-config client.properties` with the security settings.

## 5. Host settings

* **Open files:** the MM2 unit sets `LimitNOFILE=100000`; nothing else is needed.
* **Heap:** `mm2/systemd/mm2.service.d/heap.conf` sets `-Xms8g -Xmx8g`. Keep it at about half
  of RAM. The default from `connect-mirror-maker.sh` (2 GB) is too small for 24+ tasks.
* **Long links (another region):** MM2's consumer uses `receive.buffer.bytes=-1`, so Linux sizes
  the TCP window. Check that auto-tuning is allowed to grow far enough:
  `sysctl net.ipv4.tcp_rmem net.core.rmem_max` (max ≥ 16 MB is fine). The per-connection
  limit on the *broker* side (`socket.send.buffer.bytes`) is covered in docs/TUNING.md.
* **Time:** keep NTP/chrony on. The lag exporter compares message timestamps.

## 6. Next step

MM2 itself, the JMX exporter and the lag exporter: see the main [README](../README.md),
section "Install".

## Upgrading Kafka

1. Set `KAFKA_VERSION` and `KAFKA_SHA512` in the inventory (from the `.sha512` file of the new
   release on archive.apache.org).
2. `sudo scripts/install-kafka.sh`: unpacks the new release next to the old one, copies the MM2
   `*.properties` files from the old `config/` to the new one, and moves the `/opt/kafka` link.
3. Restart MM2 at a quiet time (docs/RUNBOOK.md "Restart MM2 safely"). To go back, point the
   link at the old directory and restart again: `sudo ln -sfn kafka_2.13-<old> /opt/kafka`.
