# TaskFlow 0.1.0

This is a private Java 21 library and service release. The Maven bundle contains the parent POM and seven modules. It does not include external libraries, Docker layers, credentials or a running deployment. Use Maven Central or an approved mirror for third-party dependencies.

## Use the bundle in another project

Download `taskflow-0.1.0-maven.zip`, `taskflow-0.1.0.cdx.json` and `SHA256SUMS` from the [private release](https://github.com/ThuanTran161/TaskFlow/releases/tag/v0.1.0). Compare the hashes against the trusted release before extraction. In PowerShell, from the download directory, use a fresh directory for each version.

```powershell
foreach ($line in Get-Content SHA256SUMS) {
    $expected, $file = $line -split '  ', 2
    if ((Get-FileHash -Algorithm SHA256 -LiteralPath $file).Hash -ne $expected) {
        throw "Checksum mismatch for $file"
    }
}
Expand-Archive -LiteralPath taskflow-0.1.0-maven.zip -DestinationPath taskflow-0.1.0
$repo = (Resolve-Path taskflow-0.1.0/repository).Path
mvn "-Dmaven.repo.local=$repo" -f path/to/your/pom.xml clean verify
```

Copy the dependency management and SDK dependency from the [independent producer](../samples/consumer/pom.xml). A service that runs handlers also needs `taskflow-worker`. Importing the parent as a BOM affects version selection for other libraries. Check the dependency tree in applications with their own Spring BOM. Use a private repository manager for shared builds and never republish a changed artifact at the same version. The archive is a Maven repository layout. No publication to Maven Central is required.

Use `TaskFlowClient.open()` with mounted secrets on a trusted backend. Prefer HTTP and scoped JWTs across trust boundaries. The report worker is a sample. Implement the target handler with an application-owned idempotency key, for example a unique reservation ID. Insert the receipt and perform the business update in one transaction. The [PostgreSQL test](../taskflow-tests/src/test/java/io/github/thuantran161/taskflow/InventoryIT.java) shows rollback, concurrent writers, replay after lost ACK and reconciliation. A database receipt cannot protect a separate external API call. Use the external system's idempotency mechanism and reconcile ambiguous outcomes.

## Rebuild and qualify a candidate

Use JDK 21, Maven 3.9, Node 24, OpenSSL 3, Docker Linux and Compose v2. Run from a clean checkout with no application credentials exported. Use a separate Maven cache. Stop at the first failure. The inventory duration defaults to three seconds for fast integration checks. Increase it for a sustained exercise.

```sh
mvn clean install -Dinventory.seconds=600
mvn -f samples/consumer/pom.xml clean package
node scripts/check-auth.mjs
node scripts/check-release.mjs
node scripts/check-ha.mjs
mvn -pl '!taskflow-tests' org.cyclonedx:cyclonedx-maven-plugin:2.9.1:makeAggregateBom -DoutputFormat=json -DincludeTestScope=false -DoutputName=taskflow-sbom
node scripts/package-release.mjs
trivy sbom --severity HIGH,CRITICAL --exit-code 1 target/release/taskflow-0.1.0.cdx.json
```

Check the resulting bundle with a fresh consumer cache. Compare the consumed core, Redis and SDK JAR hashes with the release build. The SBOM describes Java components. Check the OS packages separately. Build `runtime` and `redis-store` with fresh Alpine package indexes before the release rehearsals, scan both, and promote the same tested layers. For example, run the following before the Node checks.

```sh
docker build --no-cache --target runtime -t taskflow-local/runtime:check .
docker build --no-cache --target redis-store -t taskflow-local/redis:check .
trivy image --pkg-types os --scanners vuln --severity HIGH,CRITICAL --exit-code 1 taskflow-local/runtime:check
trivy image --pkg-types os --scanners vuln --severity HIGH,CRITICAL --exit-code 1 taskflow-local/redis:check
```

The Dockerfile pins its upstream base digests and installs current Alpine fixes at build time. Rebuilding later may change image contents. Record the final registry digests and retain the prior deployment manifest before cutover. Demo Compose and test fixtures use upstream images for local tests only. Do not deploy those definitions. Scanner results are a point-in-time check of package metadata. They do not guarantee absence of defects in source code, Redis itself, the JVM or downstream applications.

## Cutover and rollback

Start with a single tenant and an isolated queue. Set the outstanding limit across all producers and agree on target latency, backlog age, recovery time and allowed data loss. Verify a backup restore, DNS stability, alerts and certificate rotation before directing traffic. Keep the prior processing path available. On a breach, stop new submissions, drain or fence workers and reconcile receipts against the application database before resuming the prior path. Restore snapshots only into an isolated instance. Avoid concurrent writers during recovery. See the [operations runbook](production.md) and [local evidence](production-readiness.vi.md).
