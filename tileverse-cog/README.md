# Tileverse COG

A Java library for reading Cloud Optimized GeoTIFF (COG) files, from local disk or from cloud storage.

> **Note**: This is part of the [Tileverse](../) project. See the [main README](../README.md) for installation instructions and project overview.

## Overview

Tileverse COG opens a [Cloud Optimized GeoTIFF](https://cogeo.org/) over [Tileverse Storage](../tileverse-storage/) and reads pixel windows of its resolution levels. Opening a file verifies its layout and reads its directories, and none of its tiles. Reading a window then fetches only the tiles under it. A window of up to 1,024 tiles fetches them in one batched read, and the storage merges nearby tiles into shared requests.

The module does not decode TIFF tiles itself. It presents a window as a small TIFF of its own and hands it to a TIFF `ImageReader` registered with `javax.imageio`. It compiles against the JDK, Tileverse and the SLF4J API, and needs no GeoTools or ImageN class.

## Features

- **Pixel windows** of the full resolution image and of its overviews, decoded to a `java.awt.image.Raster`
- **Transparency masks**, fetched in the same batched read as the pixels
- **Layout verification** when a file is opened, with a reason for a rejected file
- **Collections**: the COGs of a directory or a glob, listed up to a bound and found by id
- **Shared caches** for the directories and the tile indexes of the files read
- **Multi-source support** through tileverse-storage: local files, HTTP, S3, Azure Blob Storage and Google Cloud Storage

## Installation

```xml
<dependency>
    <groupId>io.tileverse.cog</groupId>
    <artifactId>tileverse-cog</artifactId>
</dependency>
```

The version comes from `tileverse-bom`, see the [main README](../README.md#installation). The module ships with Tileverse 2.2 and later. S3, Azure and GCS URLs need `tileverse-storage-all`, or the matching `tileverse-storage-s3`, `tileverse-storage-azure` or `tileverse-storage-gcs` module.

### The decoder

Reading pixels needs a TIFF `ImageReader` able to read BigTIFF. The TIFF reader of the JDK reads classic TIFF only. The [imageio-ext](https://github.com/geosolutions-it/imageio-ext) TIFF reader reads both, and the tests of this module run with it. It is an optional dependency, and you add it yourself:

```xml
<dependency>
    <groupId>it.geosolutions.imageio-ext</groupId>
    <artifactId>imageio-ext-tiff</artifactId>
    <version>2.1.4</version>
    <scope>runtime</scope>
</dependency>
```

imageio-ext is not published to Maven Central. It resolves from the OSGeo repository:

```xml
<repositories>
    <repository>
        <id>osgeo-releases</id>
        <url>https://repo.osgeo.org/repository/release/</url>
    </repository>
</repositories>
```

Two things to know about this dependency:

- It brings other jars with it: [ImageN](https://github.com/eclipse-imagen/imagen), a JAXB runtime and aircompressor. This module calls none of them.
- When it registers with `ImageIO`, it removes the TIFF reader of the JDK from the registry of the process.

GeoTools applications have imageio-ext already.

## Usage Examples

#### Reading pixels

```java
import io.tileverse.cog.CogImage;
import io.tileverse.cog.CogImageSummary;
import io.tileverse.cog.CogWindow;
import java.awt.Rectangle;
import java.awt.image.Raster;
import java.util.Properties;

Properties params = new Properties();
params.setProperty("storage.s3.region", "eu-central-1");

try (CogImage image = CogImage.open("s3://my-bucket/scenes/2024/scene.tif", params)) {
    for (CogImage.Level level : image.levels()) {
        System.out.printf("level %d: %d x %d pixels%n", level.index(), level.width(), level.height());
    }
    CogImageSummary summary = image.summary();
    System.out.printf("%d bands of %s, %s%n", summary.bands(), summary.sampleType(), summary.compressionName());

    // 512 x 512 pixels of the full resolution level
    CogWindow window = image.window(0, new Rectangle(256, 256, 512, 512));
    Raster pixels = window.read();
    int firstSample = pixels.getSample(pixels.getMinX(), pixels.getMinY(), 0);
}
```

Level 0 is the full resolution image, and the levels after it are its overviews, largest first. The raster keeps the position of the window in the level: `getMinX()` and `getMinY()` are the coordinates of its first pixel. If the rectangle reaches outside the level, it is clamped to the level.

#### Reading through your own RangeReader

```java
import io.tileverse.storage.RangeReader;
import io.tileverse.storage.Storage;
import io.tileverse.storage.StorageFactory;
import java.net.URI;

try (Storage storage = StorageFactory.open(URI.create("s3://my-bucket/scenes/"), params)) {
    RangeReader reader = storage.openRangeReader("2024/scene.tif");
    // The image owns the reader: closing the image closes it
    try (CogImage image = CogImage.open(reader)) {
        Raster overview = image.window(2, new Rectangle(0, 0, 256, 256)).read();
    }
}
```

#### Reading the transparency mask

```java
import java.util.Optional;

CogImage.WindowAndMask windows = image.windowAndMask(0, new Rectangle(0, 0, 512, 512));
Raster pixels = windows.pixels().read();
Optional<CogWindow> maskWindow = windows.mask();
if (maskWindow.isPresent()) {
    // One band, zero where the image has no data
    Raster mask = maskWindow.get().read();
}
```

The tiles of the pixels and of the mask are fetched together, in one batched read.

#### Using your own decoder

`CogWindow.read()` is a convenience. To drive an `ImageReader` yourself, for example to decode into your own image type or to defer the decoding, take the TIFF stream of the window:

```java
import java.awt.image.BufferedImage;
import javax.imageio.ImageReadParam;
import javax.imageio.ImageReader;
import javax.imageio.stream.ImageInputStream;

CogWindow window = image.window(1, new Rectangle(100, 100, 200, 200));

// reader: a TIFF ImageReader able to read BigTIFF
try (ImageInputStream stream = window.openStream()) {
    reader.setInput(stream);
    ImageReadParam param = reader.getDefaultReadParam();
    param.setSourceRegion(window.sourceRegion());
    BufferedImage decoded = reader.read(0, param);
}
```

The stream covers the whole tiles under the window, and `sourceRegion()` locates the window inside it. `CogImage.openMetadataStream()` returns a stream with the TIFF tags of the full resolution image and no pixels. Read the GeoTIFF keys, the pixel scale, the tie points and the GDAL nodata value from it.

#### Listing a directory or a glob

```java
import io.tileverse.cog.collection.CogCollection;
import io.tileverse.cog.collection.CogListing;
import io.tileverse.cog.collection.CogLocation;

CogLocation location = CogLocation.parse("s3://my-bucket/scenes/**/*.tif", params);
if (location instanceof CogLocation.Collection container) {
    try (CogCollection collection = CogCollection.open(container, params)) {
        // Examine at most 10,000 entries, keep at most 1,000 items
        CogListing listing = collection.list(10_000, 1_000);
        for (CogCollection.Item item : listing.byId().values()) {
            System.out.println(item.id() + " at " + item.uri());
        }
        if (!listing.complete()) {
            System.out.println("the collection holds more than the bounds allow");
        }

        Optional<CogCollection.Item> scene = collection.find("2024/scene.tif");
        if (scene.isPresent()) {
            RangeReader reader = scene.get().open();
            try (CogImage image = CogImage.open(reader)) {
                // ...
            }
        }
    }
}
```

`CogLocation.parse` tells what a URL names: one object or a collection. Collections are directories (URLs ending in a slash) and globs (URLs with a `*`). Some URLs have neither shape and no TIFF extension, such as `s3://my-bucket/scenes`. They may name an object or a directory, and parse to a `CogLocation.Probed`. Collections keep the objects with a `.tif` or `.tiff` extension, in any letter case, and leave out hidden files. The id of an item is its key relative to the container, here `2024/scene.tif` under `s3://my-bucket/scenes/`. Plain HTTP has no listing.

## Caching

- **Directories and tile indexes.** They stay in two partitions of the shared Tileverse metadata cache, under the identity of the object. Opening the same object again reads nothing from it until tiles are needed. The system property `io.tileverse.cache.metadata.max-size` sets the budget, and `CogCaches.clearAll()` empties the shared caches.
- **Tiles.** The storage caches the byte ranges of the tiles when the `storage.caching.enabled` parameter is on. Local files have no byte range cache.

## Supported files

Accepted:

- Tiled TIFF and BigTIFF, in either byte order
- With or without overviews, and with or without transparency masks
- With or without the GDAL ghost header
- Files with tiles holding no data (GDAL `SPARSE_OK=TRUE`), under Deflate, ZSTD and PackBits compression. The decoder fills those tiles, as described in [Format support](https://tileverse.io/cog/reference/format-support/#tiles-without-data)
- The compressions read by the decoder. With imageio-ext the tests cover uncompressed, Deflate, LZW, JPEG and ZSTD tiles

Rejected when the file is opened, with a `CogVerificationException` and its `reason()`:

| Reason | The file |
| :--- | :--- |
| `NOT_TIFF` | is not a TIFF or a BigTIFF |
| `STRIPPED` | is a stripped TIFF. Write it again with `gdal_translate -of COG` |
| `METADATA_AFTER_TILE_DATA` | has a directory or an index array at or after its tile data, like a tiled TIFF with overviews appended by `gdaladdo` |
| `INCOMPATIBLE_EDITION` | declares `KNOWN_INCOMPATIBLE_EDITION=YES` in its ghost header |
| `IFD_CHAIN_TOO_LONG` | has more than 64 directories, or a chain of directories looping back |
| `NO_TILE_OFFSETS` | has a directory without the tags of a tiled image, or holds only mask directories |

Malformed files, such as one cut short inside a directory, are rejected with a null `reason()`.

The reader does not require georeferencing. `CogImageSummary.epsgCode()` reports the projected or geographic EPSG code of a file when it declares one. `pixelSize()` reports the ground size of its pixels, in the units of that CRS.

## Documentation

- [COG guide](https://tileverse.io/cog/) - overview and concepts
- [Reading COGs](https://tileverse.io/cog/how-to/read-cog/) - windows, masks, decoders and collections
- [Format support](https://tileverse.io/cog/reference/format-support/) - accepted files, the URL grammar and the cost of reads

## Related Modules

- **[tileverse-storage](../tileverse-storage/)**: Provides the underlying data access layer
- **[tileverse-pmtiles](../tileverse-pmtiles/)** and **[tileverse-versatiles](../tileverse-versatiles/)**: Readers of tile archives

## Further Reading

- **[Cloud Optimized GeoTIFF](https://cogeo.org/)**: The format and its layout rules
- **[GDAL COG driver](https://gdal.org/en/stable/drivers/raster/cog.html)**: Writes the files read by this module
- **[Tileverse Documentation](https://tileverse.io)**: Complete documentation for all Tileverse libraries
