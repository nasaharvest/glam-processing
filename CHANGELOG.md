# CHANGELOG

## v0.6.0 (2026-12-08)

### Feature

* feat: add VIIRS/NOAA-21 (VJ209H1) support

Suomi NPP VIIRS science data products (VNP*) were permanently retired by
NASA on 2026-11-02. VJ209H1 (NOAA-21/JPSS-2) is the designated primary
replacement. Adds VJ209H1 to SUPPORTED_DATASETS and generalizes the
VIIRS-specific HDF5 geolocation/transform correction (previously gated on
a &#34;VNP&#34; substring check) to cover any VIIRS platform (VNP*/VJ1*/VJ2*) via
a new is_viirs() helper.

Co-Authored-By: Claude Sonnet 5 &lt;noreply@anthropic.com&gt; ([`6f69e39`](https://github.com/nasaharvest/glam-processing/commit/6f69e39381021680ab23048845767868777ea5fe))

## v0.5.2 (2026-11-30)

### Fix

* fix: update UCSB CHIRPS download URLs for Oct 2026 site restructure

UCSB moved CHIRPS-2.0 from a flat products/CHIRPS-2.0/ path to a
versioned products/CHIRPS/v2.0/ layout (alongside a new v3.0), which
silently broke get_new_rasters for chirps-precip: requests against the
old 404&#39;d path returned no links, logged as &#34;files downloaded: []&#34;
with no error, so the job appeared to succeed while finding nothing.

Co-Authored-By: Claude Sonnet 5 &lt;noreply@anthropic.com&gt; ([`69c0133`](https://github.com/nasaharvest/glam-processing/commit/69c01339bc2f2b76b9ca031984357be841880913))

## v0.5.1 (2026-09-16)

### Fix

* fix: correctly enumerate day-level prefixes for CDSE SWI queries

The CDSE S3 endpoint always applies directory-style delimiting: a
month-level prefix (e.g. .../2026/07/) returns CommonPrefixes (day
folders) instead of a flat file listing, even without passing
Delimiter. query_composites assumed standard recursive S3 listing at
month granularity, so it silently found nothing for any month with
day subfolders (i.e. every month), leaving copernicus-swi stuck
months behind the source. Now enumerates day-level prefixes first,
then lists files within each one directly.

Co-Authored-By: Claude Sonnet 5 &lt;noreply@anthropic.com&gt; ([`99de020`](https://github.com/nasaharvest/glam-processing/commit/99de02018c3315f8e32717a399672e832596844d))

## v0.5.0 (2026-03-12)

### Build

* build: refactor pyproject.toml to align with PEP 508 standards

- Changed project metadata section from [tool.poetry] to [project].
- Updated authors format to a more structured format.
- Specified Python version requirement to &gt;=3.12, &lt;4.0.
- Added explicit dependencies with version constraints.
- Adjusted script section to reflect new project structure.
- Updated semantic release version path to match new project metadata. ([`be7575c`](https://github.com/nasaharvest/glam-processing/commit/be7575cf101031e24db80e2bd5801bfc7076f0bf))

### Feature

* feat: add authentication and download process for CDSE datasets ([`c9a4aa6`](https://github.com/nasaharvest/glam-processing/commit/c9a4aa68a20686c9921b03385e4fc204dc09f92b))

## v0.4.4 (2025-03-04)

### Fix

* fix: modify granule length assertion ([`853ff14`](https://github.com/nasaharvest/glam-processing/commit/853ff14447493193a74dba5351d002151a0146c2))

## v0.4.3 (2025-02-19)

### Fix

* fix: assert granule length to avoid incomplete composites ([`5d61e13`](https://github.com/nasaharvest/glam-processing/commit/5d61e1358d4ec7f568e366360d61f0b542d62dd3))

* fix: additional granule filtering for composite creation ([`a802ce3`](https://github.com/nasaharvest/glam-processing/commit/a802ce356b9dfcad0f2bad4a8fa0b46769e59332))

## v0.4.2 (2025-02-18)

### Fix

* fix: handle list index error from earthaccess granule query ([`c6ed1fc`](https://github.com/nasaharvest/glam-processing/commit/c6ed1fc9aa3edefd809f5f45144cae35fbc36d41))

## v0.4.1 (2025-02-17)

### Fix

* fix: add gdal cog driver option ([`a2be38a`](https://github.com/nasaharvest/glam-processing/commit/a2be38a9dff35ae5bc825d477433f30a093e0694))

## v0.4.0 (2025-02-14)

### Feature

* feat: add earthaccess authentication from environment variables as default strategy ([`cf6ff70`](https://github.com/nasaharvest/glam-processing/commit/cf6ff70d75554c48e1af8dff0558cd1490f02ede))

### Refactor

* refactor: rearrange Dockerfile commands
update .dockerignore and .gitignore for local .env file ([`59829fa`](https://github.com/nasaharvest/glam-processing/commit/59829fa026ed4853551db504c03937778cdc0312))

* refactor: rearrange Dockerfile ([`2b94c53`](https://github.com/nasaharvest/glam-processing/commit/2b94c53211a9bdcec3b72242078885328752ce13))

## v0.3.3 (2025-01-08)

### Fix

* fix: disable ssl verification in CLMSDownloader ([`cf46cf2`](https://github.com/nasaharvest/glam-processing/commit/cf46cf237065ac93d5675324065521bd84462382))

## v0.3.2 (2025-01-03)

### Fix

* fix: correct omission of MYD13Q1 from MODIS pre-generated VI masking ([`c4baefc`](https://github.com/nasaharvest/glam-processing/commit/c4baefc1a810d371028436d248928071dfe29e33))

## v0.3.1 (2024-12-13)

### Build

* build: add docker configuration files ([`8695747`](https://github.com/nasaharvest/glam-processing/commit/86957474eefa994ed6c88f1fb1b63f2c06c72d08))

### Fix

* fix: add beautifulsoup dependency ([`e2b7dc7`](https://github.com/nasaharvest/glam-processing/commit/e2b7dc7e46ae6b2b9fee32da811cb2759bae5ddd))

## v0.3.0 (2024-09-18)

### Feature

* feat: add utility funtions in utils.py

Add functions to create mean and median geotiffs from list of files. ([`69de3ad`](https://github.com/nasaharvest/glam-processing/commit/69de3add7a112a5c078c8a94192c55b46d4d1301))

## v0.2.0 (2024-09-04)

### Build

* build: update main.yml ([`992acb6`](https://github.com/nasaharvest/glam-processing/commit/992acb6826729063d5714976f95eaec5ca8d08ab))

### Documentation

* docs: update README ([`60caecb`](https://github.com/nasaharvest/glam-processing/commit/60caecbd9345a69443e32912cf06fb58914719ae))

### Feature

* feat: add cli command to get dataset info ([`c23ef04`](https://github.com/nasaharvest/glam-processing/commit/c23ef04b470c87f285164dfbb026837161fcbe4a))

## v0.1.0 (2024-09-04)

### Unknown

* Create main.yml ([`f3d1e82`](https://github.com/nasaharvest/glam-processing/commit/f3d1e82e02e77eda05ed2e3b745d94c699abe961))

* initial commit ([`b66f1a8`](https://github.com/nasaharvest/glam-processing/commit/b66f1a8a408f4eeaa9eb3f955a9bee9b9b3373b2))
