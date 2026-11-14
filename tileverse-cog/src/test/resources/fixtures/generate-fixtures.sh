#!/usr/bin/env bash
#
# Copyright (c) 2026 Multiversio LLC.
#
# SPDX-License-Identifier: Apache-2.0
#
# Regenerates the GDAL-derived COG test fixtures next to this script. Run it locally when a
# fixture needs to change and commit the generated files; CI never needs GDAL.
#
#   ./generate-fixtures.sh

set -euo pipefail
cd "$(dirname "$0")"

command -v gdal_translate >/dev/null || { echo "gdal required" >&2; exit 1; }

# cog_planar.tif needs the INTERLEAVE option of the COG driver. Without it, GDAL writes the bands
# interleaved by pixel.
cog_driver="$(gdalinfo --format COG)"
[[ "$cog_driver" == *INTERLEAVE* ]] || { echo "the COG driver of this GDAL has no INTERLEAVE option" >&2; exit 1; }

# 1024x1024 3-band byte in EPSG:32633 at 1 m/pixel: big enough for the COG driver to write
# overviews, small enough for a constant-color COG to stay well under 1 MB.
gdal_create -outsize 1024 1024 -bands 3 -ot Byte -burn 90 140 200 \
  -a_srs EPSG:32633 -a_ullr 500000 6000000 501024 5998976 base.tif

for c in DEFLATE LZW JPEG ZSTD; do
  out="cog_$(echo "$c" | tr '[:upper:]' '[:lower:]').tif"
  if gdal_translate -q -of COG -co "COMPRESS=$c" -co BLOCKSIZE=256 base.tif "$out"; then
    echo "wrote $out"
  else
    echo "SKIPPED $out (codec unavailable in this GDAL build)"
  fi
done

gdal_translate -q -of COG -co COMPRESS=DEFLATE -co BLOCKSIZE=256 -co BIGTIFF=YES base.tif cog_bigtiff.tif

# cog_deflate.tif plus a declared nodata value, metadata invisible to a pixel comparison.
gdal_translate -q -of COG -co COMPRESS=DEFLATE -co BLOCKSIZE=256 -a_nodata 0 base.tif cog_nodata.tif

# Rejection fixtures: a stripped TIFF, and a tiled TIFF with an overview IFD appended by gdaladdo
# after the tile data instead of before it. DEFLATE keeps them small and has no bearing on either
# check.
gdal_translate -q -of GTiff -co COMPRESS=DEFLATE base.tif reject_stripped.tif
gdal_translate -q -of GTiff -co TILED=YES -co BLOCKXSIZE=256 -co BLOCKYSIZE=256 -co COMPRESS=DEFLATE base.tif reject_appended_overviews.tif
gdaladdo -q -r average reject_appended_overviews.tif 2

# cog_none.tif is uncompressed, and the 1024px base would make it weigh megabytes. Its own source
# is one 256px block per axis: a single unpadded tile and no overviews, which no test needs from it.
gdal_create -outsize 256 256 -bands 3 -ot Byte -burn 90 140 200 \
  -a_srs EPSG:32633 -a_ullr 500000 6000000 500256 5999744 base_small.tif
gdal_translate -q -of COG -co COMPRESS=NONE -co BLOCKSIZE=256 base_small.tif cog_none.tif
echo "wrote cog_none.tif"

# A distinct scale and offset per band, for pixel rescaling. Stacking single-band copies through a
# VRT is the only way to make gdal_translate record distinct values per band.
gdal_create -outsize 512 512 -bands 3 -ot Byte -burn 90 140 200 \
  -a_srs EPSG:32633 -a_ullr 500000 6000000 500512 5999488 base_scaled.tif
gdal_translate -q -b 1 -a_scale 0.5 -a_offset -10 base_scaled.tif scaled_b1.tif
gdal_translate -q -b 2 -a_scale 0.25 -a_offset 5 base_scaled.tif scaled_b2.tif
gdal_translate -q -b 3 -a_scale 2 -a_offset -100 base_scaled.tif scaled_b3.tif
gdalbuildvrt -q -separate scaled.vrt scaled_b1.tif scaled_b2.tif scaled_b3.tif
gdal_translate -q -of COG -co COMPRESS=DEFLATE -co BLOCKSIZE=256 scaled.vrt cog_scaled.tif
echo "wrote cog_scaled.tif"
rm -f base_scaled.tif scaled_b1.tif scaled_b2.tif scaled_b3.tif scaled.vrt

# A per-dataset transparency mask, as GDAL marks the empty area of JPEG orthophotos, where lossy
# compression would blur a nodata value: opaque over a rectangle crossing tile edges, with one
# mask directory per resolution level. The polygon has no CRS on purpose: GeoJSON coordinates
# would be read as longitude and latitude and reprojected off the raster.
gdal_create -outsize 1024 1024 -bands 4 -ot Byte -burn 90 140 200 0 \
  -a_srs EPSG:32633 -a_ullr 500000 6000000 501024 5998976 base_masked.tif
printf 'WKT\n"POLYGON ((500300 5999800,500800 5999800,500800 5999300,500300 5999300,500300 5999800))"\n' > opaque.csv
gdal_rasterize -q -b 4 -burn 255 opaque.csv base_masked.tif
gdal_translate -q -of COG -co COMPRESS=DEFLATE -co BLOCKSIZE=256 -b 1 -b 2 -b 3 -mask 4 base_masked.tif cog_masked.tif
echo "wrote cog_masked.tif"
rm -f base_masked.tif opaque.csv

# A sparse file: GDAL leaves out the tiles holding only nodata, with a zero offset and byte count. The top-left quarter
# is nodata, the first tile of the full resolution and of the first overview included. The polygon has no CRS for the
# reason given for the mask.
gdal_create -outsize 1024 1024 -bands 3 -ot Byte -burn 90 140 200 \
  -a_srs EPSG:32633 -a_ullr 500000 6000000 501024 5998976 base_sparse.tif
printf 'WKT\n"POLYGON ((500000 6000000,500512 6000000,500512 5999488,500000 5999488,500000 6000000))"\n' > nodata.csv
gdal_rasterize -q -b 1 -b 2 -b 3 -burn 0 -burn 0 -burn 0 nodata.csv base_sparse.tif
gdal_translate -q -of COG -co COMPRESS=DEFLATE -co BLOCKSIZE=256 -co SPARSE_OK=TRUE -a_nodata 0 \
  base_sparse.tif cog_sparse.tif
echo "wrote cog_sparse.tif"
rm -f base_sparse.tif nodata.csv

# A sparse file with a nodata value other than zero: a tile filled with nodata differs from a tile of zeros. One band
# of four tiles, the top-left one nodata.
gdal_create -outsize 512 512 -bands 1 -ot Byte -burn 90 \
  -a_srs EPSG:32633 -a_ullr 500000 6000000 500512 5999488 base_sparse_nodata.tif
printf 'WKT\n"POLYGON ((500000 6000000,500256 6000000,500256 5999744,500000 5999744,500000 6000000))"\n' > nodata.csv
gdal_rasterize -q -b 1 -burn 255 nodata.csv base_sparse_nodata.tif
gdal_translate -q -of COG -co COMPRESS=DEFLATE -co BLOCKSIZE=256 -co SPARSE_OK=TRUE -a_nodata 255 \
  base_sparse_nodata.tif cog_sparse_nodata.tif
echo "wrote cog_sparse_nodata.tif"
rm -f base_sparse_nodata.tif nodata.csv

# Sample types and layouts beyond 3-band bytes, each with values varying across its 2 x 2 tiles: 16-bit and 32-bit
# float samples with their predictors, a palette image, and bands stored in separate planes. The gradients need the
# GDAL Python bindings and numpy.
python3 - <<'PYTHON'
import numpy
from osgeo import gdal

WIDTH, HEIGHT = 512, 384
y, x = numpy.mgrid[0:HEIGHT, 0:WIDTH]

def write(name, bands, gdal_type, color_table=None):
    source = gdal.GetDriverByName("GTiff").Create(name, WIDTH, HEIGHT, len(bands), gdal_type)
    source.SetGeoTransform([500000, 1, 0, 6000000, 0, -1])
    source.SetProjection("EPSG:32633")
    for index, values in enumerate(bands, start=1):
        source.GetRasterBand(index).WriteArray(values)
    if color_table is not None:
        source.GetRasterBand(1).SetRasterColorTable(color_table)
    source = None

write("src_uint16.tif", [(x * 37 + y * 113) % 65536], gdal.GDT_UInt16)
write("src_float32.tif", [(x * 0.5 - y * 0.25).astype(numpy.float32)], gdal.GDT_Float32)
palette = gdal.ColorTable()
for entry in range(8):
    palette.SetColorEntry(entry, (entry * 32, 255 - entry * 32, (entry * 97) % 256, 255))
write("src_palette.tif", [((x // 32 + y // 32) % 8).astype(numpy.uint8)], gdal.GDT_Byte, palette)
write("src_planar.tif", [(x % 256).astype(numpy.uint8), (y % 256).astype(numpy.uint8),
                         ((x + y) % 256).astype(numpy.uint8)], gdal.GDT_Byte)
PYTHON
gdal_translate -q -of COG -co COMPRESS=DEFLATE -co PREDICTOR=YES -co BLOCKSIZE=256 -co OVERVIEWS=NONE src_uint16.tif cog_uint16.tif
gdal_translate -q -of COG -co COMPRESS=DEFLATE -co PREDICTOR=YES -co BLOCKSIZE=256 -co OVERVIEWS=NONE src_float32.tif cog_float32.tif
gdal_translate -q -of COG -co COMPRESS=DEFLATE -co BLOCKSIZE=256 -co OVERVIEWS=NONE src_palette.tif cog_palette.tif
gdal_translate -q -of COG -co COMPRESS=DEFLATE -co BLOCKSIZE=256 -co OVERVIEWS=NONE -co INTERLEAVE=BAND src_planar.tif cog_planar.tif
echo "wrote cog_uint16.tif cog_float32.tif cog_palette.tif cog_planar.tif"
rm -f src_uint16.tif src_float32.tif src_palette.tif src_planar.tif

rm -f base.tif base_small.tif
ls -la ./*.tif
