# Getting Started

Tileverse is published on Maven Central. Import the BOM to manage the versions, then add the modules you need.

## Installation

=== "Maven"

    ```xml
    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>io.tileverse</groupId>
                <artifactId>tileverse-bom</artifactId>
                <version>2.1.2</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
        </dependencies>
    </dependencyManagement>

    <dependencies>
        <dependency>
            <groupId>io.tileverse.storage</groupId>
            <artifactId>tileverse-storage-all</artifactId>
        </dependency>
        <dependency>
            <groupId>io.tileverse.pmtiles</groupId>
            <artifactId>tileverse-pmtiles</artifactId>
        </dependency>
    </dependencies>
    ```

=== "Gradle"

    ```kotlin
    dependencies {
        implementation(platform("io.tileverse:tileverse-bom:2.1.2"))

        implementation("io.tileverse.storage:tileverse-storage-all")
        implementation("io.tileverse.pmtiles:tileverse-pmtiles")
    }
    ```

Without the BOM, give each dependency its version, `2.1.2`. Tileverse needs Java 17 or later, and Maven 3.9 or Gradle 7 or later.

Since 2.2, `io.tileverse:tileverse-dependencies` manages the versions of the third-party libraries used by Tileverse, such as Caffeine, Jackson, JTS and the compression libraries. Import it before `tileverse-bom` to build against the versions tested with Tileverse.

### Native Brotli decoding

Tileverse decodes Brotli with a pure-Java decoder. To decode with the native library instead, add [Brotli4j](https://github.com/hyperxpro/Brotli4j) and the native jar of each platform running the application. The snippets below take their versions from `tileverse-dependencies`, imported as described above. The Brotli4j POM adds only the native jar of the machine running the Maven build, and Gradle adds none.

=== "Maven"

    ```xml
    <dependency>
        <groupId>com.aayushatharva.brotli4j</groupId>
        <artifactId>brotli4j</artifactId>
    </dependency>
    <dependency>
        <groupId>com.aayushatharva.brotli4j</groupId>
        <artifactId>native-linux-x86_64</artifactId>
        <scope>runtime</scope>
    </dependency>
    ```

=== "Gradle"

    ```kotlin
    dependencies {
        implementation("com.aayushatharva.brotli4j:brotli4j")
        runtimeOnly("com.aayushatharva.brotli4j:native-linux-x86_64")
    }
    ```

Apache HttpClient 5.6 asks HTTP servers for Brotli whenever Brotli4j is on the classpath, and decodes their answers without loading the native library. An application using HttpClient 5.6 must load the native library at startup with `Brotli4jLoader.ensureAvailability()`, or its requests answered with Brotli fail.

## Modules

| Group | Artifact | Contents |
| :--- | :--- | :--- |
| `io.tileverse.io` | `tileverse-io` | The byte buffer pool, byte ranges, and stream and channel adapters over buffers |
| `io.tileverse.io` | `tileverse-io-ffm` | A pool of native memory segments, for Java 25 or later |
| `io.tileverse.cache` | `tileverse-cache` | The in-memory caches used by the storage cache and the archive readers |
| `io.tileverse.storage` | `tileverse-storage-core` | The `Storage` and `RangeReader` APIs, with the local file and HTTP backends |
| `io.tileverse.storage` | `tileverse-storage-s3` | Amazon S3 and S3-compatible services |
| `io.tileverse.storage` | `tileverse-storage-azure` | Azure Blob Storage and Data Lake Storage Gen2 |
| `io.tileverse.storage` | `tileverse-storage-gcs` | Google Cloud Storage |
| `io.tileverse.storage` | `tileverse-storage-all` | The four storage modules above |
| `io.tileverse.pmtiles` | `tileverse-pmtiles` | The PMTiles reader and tile stores |
| `io.tileverse.versatiles` | `tileverse-versatiles` | The VersaTiles reader and tile stores |
| `io.tileverse.cog` | `tileverse-cog` | The Cloud Optimized GeoTIFF reader |
| `io.tileverse.vectortiles` | `tileverse-vectortiles` | The Mapbox Vector Tiles codec |
| `io.tileverse.tilematrixset` | `tileverse-tilematrixset` | The OGC Tile Matrix Set model |
| `io.tileverse.tilestore` | `tileverse-tilestore` | The tile store API shared by the archive readers |
| `io.tileverse.compression` | `tileverse-compression` | The gzip, Brotli and Zstandard codecs used by the archive readers |

One application can combine the cloud storage modules: none of them depends on Netty, and their SDK versions come from one curated set.

## Next steps

- [Why tileverse-storage?](storage/explanation/why.md): who the storage library is built for, how it compares with other Java storage libraries, and when to use another one.
- [Read PMTiles](pmtiles/how-to/read-pmtiles.md): open an archive on a local disk, a web server or a cloud bucket, then read and decode its tiles.
- [Read Versatiles](versatiles/how-to/read-versatiles.md): the same for VersaTiles containers.
- [Read COGs](cog/how-to/read-cog.md): open a Cloud Optimized GeoTIFF and read pixel windows of its levels.
