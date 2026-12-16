Versions
========
1.43.0 (2026-11-17)
-------------------

- Key smartstacks on the per-stack `STACKID` header instead of `MOLUID`, so several
  stacks from one Configuration no longer overwrite or mix into each other. Frames
  without `STACKID` are rejected, so sites need site-software 3.12.0 or later. The
  `moluid` column in the `stacks` and `stackframes` tables is renamed to `stack_id`;
  run the alembic migration before starting the new containers
- Fpack the smartstack e45 before sending it to the archive
- Set ORIGNAME on the smartstack e45 to its own basename instead of the first
  stackframe's, removing a phantom related frame in the archive
- Raise the stacking supervisor's open-file soft limit to the hard limit at startup so
  long smartstacks no longer fail with "Too many open files"

1.42.0 (2026-10-22)
-------------------

- Skip inactive instruments in the site calibration cache: only instruments with a
  master calibration in the last `--inactive-instrument-days` (default 90 via
  `CACHE_INACTIVE_INSTRUMENT_DAYS` in docker-compose-site.yml) are cached

1.41.1 (2026-10-21)
-------------------

- Wait for database initialization and replication in the stacking supervisor at
  startup instead of crash-looping until the instruments table is available

1.41.0 (2026-10-21)
-------------------

- Cache an uncompressed copy of each super calibration beside the compressed file the
  site download worker fetches, and read it during stackframe reduction to skip
  decompression

1.40.1 (2026-10-21)
-------------------

- Fix smartstack e91 reductions failing in PhotometricCalibrator on numpy float32
  header values (L1MEDIAN) that could not be serialized to JSON

1.40.0 (2026-10-12)
-------------------

- Skip reduction stages not needed for smartstack stackframes (cosmic ray detection,
  source detection, WCS, photometry, and related QC)
- Recover missing archive frame IDs in the calibration download worker so those
  calibrations are cached instead of re-downloaded
- Avoid mapping CCDData uncertainty arrays to disk twice
- Avoid unnecessary copies in MosaicCreator for single-component frames that already
  match the output geometry

1.39.1 (2026-09-29)
-------------------

- Restore plugin compatibility (banzai-floyds, banzai-nres): calibration stacking
  (``init_master_frame`` and ``CalibrationStacker``) uses each frame's primary HDU again
  instead of requiring an HDU named 'SCI'.
- Preserve archive frame IDs when registering BPMs and super calibrations, and save
  IDs recovered during reduction

1.39.0 (2026-09-28)
-------------------

- Support single instrument stacking in scheduling.schedule_calibration_stacking to be more
  compatible with banzai-web.

1.38.18 (2026-09-28)
--------------------

- add workflows that perform a release to PyPI
- Use basic, PyPI dependency for astropy

1.38.2 (2026-09-02)
-------------------

- Support reduction of smartstacks (e45 -> e91) in AWS banzai

1.38.1 (2026-08-25)
-------------------

- Expect smartstack stackframes to have obstype=SUB_EXP
  (filenames use n00 for raw, n09 for reduced)

1.38.0 (2026-08-25)
-------------------

- Initial complete site-side smartstacking capabilities to build and ship e45
  preview jpgs, and final jpg/fits data products
- Reworked smartstack database state and workers to support timeout
  finalization, bounded retries, and restart recovery
- Made the site deployment smartstack-only and added structured lifecycle
  logging
- Known issue: calibration stacking requires an HDU named 'SCI', which breaks
  banzai-floyds and banzai-nres. Affects 1.38.0 - 1.39.0; fixed in 1.39.1.

1.37.1 (2026-07-22)
-------------------

- Update to internal archive urls
- Increased tmp storage using volumes instead of ephemeral storage

1.37.0 (2026-06-24)
-------------------

- Added site-side smart-stacking routine for ingesting and reducing stackframes
  and tracking stack completion.
- Separated Redis and RabbitMQ into reusable site deployment dependencies.
- Improved calibration-cache reliability and site end-to-end testing.
- Moved ``post_to_archive_queue`` from ``banzai.utils.file_utils`` to
  ``banzai.utils.messaging``; plugins (banzai-floyds, banzai-nres) must update imports.

1.36.3 (2026-06-23)
-------------------

- Remove related frames from basename query in requeing to reduce load on archive
- Updated to new internal archive url
- Fix to search for id in related frames when requeuing

1.36.2 (2026-06-23)
-------------------

- Bump ingester to use tagged version instead of branch

1.36.1 (2026-05-26)
-------------------

- Fix to banzai.utils.date_utils.local_to_utc to take both datetime
  and time objects.

1.36.0 (2026-05-08)
-------------------

- Added daily requeuing mechanism to the celery cron

1.35.2 (2026-04-22)
-------------------

- Add OBSGEO keywords to headers to suppress astropy warning
- Shortened comments in headers to prevent truncation
- Fixed path in alembic.ini

1.35.1 (2026-04-20)
-------------------

- Added authentication to the observation portal to get the times when
  calibration blocks are scheduled.

1.35.0 (2026-04-16)
-------------------

- Pulling in fixed version of astropy that no longer
  fpacks data incorrectly

1.34.0 (2026-04-08)
-------------------

- Added an alembic migration to go from old versions of the banzai instrument
  table to current version that has simplified uniqueness constraints

1.33.2 (2026-04-07)
-------------------

- Suppress ingester warning for opentsdb if OPENTSDB_HOSTNAME env variable is not set.

1.33.1 (2026-04-07)
-------------------

- Update psycopg to v3 to work with the defaults in sqlalchemy 2

1.33.0 (2026-03-30)
-------------------

- Switch to using uv. Drop python 3.10 support because astropy
  does not support 3.10 and numpy 2 simultaneously
- Bugfix in retry logic when downloading from the archive

1.32.1 (2026-03-27)
-------------------

- Another timeout added to fix transient archive failures

1.32.0 (2026-03-25)
-------------------

- Updated calibration frame archive searches to use basename_exact param
- If we have to pull a calibration frame from the archive via basename, we store the frame id
  for future use in queries

1.31.0 (2026-03-17)
-------------------

- Added calibration cache system for site deployments

1.30.0 (2026-03-05)
-------------------

- Migrated to use astropy.time to parse date times which should be more robust against format
  differeces

1.29.0 (2026-02-20)
-------------------

- Added a check to see if the public date is included in the shipper so we don't override it

1.28.0 (2026-01-14)
-------------------

- Added support for local/site deployments with docker-compose-site.yml
- Added configuration for using a separate calibration database (CAL_DB_ADDRESS)

1.27.0 (2025-10-27)
-------------------

- Setup BANZAI to be deployable via Skaffold

1.26.0 (2025-09-15)
-------------------

- Renamed banzai.celery to be banzai.scheduling to be more general and to ensure python 3.13
  compatibility

1.25.0 (2025-09-05)
-------------------

- Added infrastructure to push metrics to opentelemetry dbs

1.24.6 (2025-08-28)
-------------------

- Add a notebook with a runnable example of a manual reduction procedure
- Allow adding calibration files to the database without also uploading to the archive

1.24.5 (2025-08-21)
-------------------

- Throw an exception when the ingester fails rather than creating an empty frame object.

1.24.4 (2025-06-18)
-------------------

- Exclude astropy 7.1 from depedencies as it produced files cfitsio could not open

1.24.3 (2025-06-17)
-------------------

- Reduced astropy requirement to >=5 for nres

1.24.2 (2025-06-12)
-------------------

- Turn on celery events in deployment to use in flower
- Minor bugfix if we get rate limited by the archive

1.24.1 (2025-04-29)
-------------------

- Automatically build linux/arm64 (Mac on Apple silicon) on tag

1.24.0 (2025-03-19)
-------------------

- Reversion back to 1.22.0 once memory issues were resolved.

1.23.0 (2025-03-17)
-------------------

- Emergency reversion of 1.22.0 due to memory issues

1.22.0 (2025-03-17)
-------------------

- Reverted the addition of prefer-same-block-cals, check-public-cals, and prefer-same-proposal-cals
  banzai imaging does not use them so refactoring to inject them only in floyds

1.21.0 (2025-02-12)
-------------------

- Added the ability to change the proposal of a frame before saving
- Refactored how RA and Dec are pulled from the header so that they can be overridden

1.20.2 (2025-02-10)
-------------------

- Bugfix to logging on reduction stopped
- Updated the alembic scripts because the migration was taking too long
- Dependencies and package build are now managed by poetry

1.20.1 (2025-02-05)
-------------------

- Added tso proposals to be instantly public

1.20.0 (2024-12-11)
-------------------

- Added functionality to delay processing until after the end of the observing block
- Added the ability to only use public calibrations
- Added the ability to prefer calibrations taken within the same block or with the same proposal

1.19.1 (2024-11-05)
-------------------

- Added extra logging and try excepts to catch frames that bypass silently

1.19.0 (2024-10-16)
-------------------

- Added the ability to read fits files that are pre downloaded and are already in memory

1.18.4 (2024-10-18)
-------------------

- Fix to the url of the observation portal in the deployment.

1.18.3 (2024-10-04)
-------------------

- Update exception handling for photometric calibrator to handle general base exceptions from the requests library

1.18.2 (2024-08-28)
-------------------

- Fix call to start celery beat for celery 5

1.18.1 (2024-08-28)
-------------------

- Update celery config to turn off gossip and mingle as workers were missing lots of heartbeats and were throwing errors. See <https://www.cloudamqp.com/docs/celery.html#commandline-arguments> for details

1.18.0 (2024-08-09)
-------------------

- Added support for frames that are composed of sub-exposures that
  are stacked at site

1.17.0 (2024-04-24)
-------------------

- We now omit sources in the photometry stage that have an area larger than 1000 pixels as they lead to long
  processing times and are almost invariably spurious.

1.16.1 (2024-04-23)
-------------------

- Correction to aperture photometry. We were incorrectly using the radius instead of the diameter

1.16.0 (2024-04-18)
-------------------

- Calibration frames are now associated with output data products rather than frames
  so that we have more than one calibration data product produced per frame.

1.15.2 (2024-04-12)
-------------------

- Fix to fpacking data when the image data array is None

1.15.1 (2024-02-29)
-------------------

- Minor fixes in photometry when there are bad pixels near the image edges

1.15.0 (2024-02-14)
-------------------

- Migrated photometry extraction to be done by astropy's photutils instead of SEP.

1.14.1 (2024-01-29)
-------------------

- Fix for null instrument/instrument size to allow processing to continue

1.14.0 (2024-01-22)
-------------------

- Split worker queues for small and large images
- Update e2e tests to run on github actions

1.13.1 (2023-10-31)
-------------------

- bugfix to the docker build

1.13.0 (2023-10-31)
-------------------

- Refreshed build enviornment
- We now push tags to ghcr.io instead of an internal docker registry

1.12.0 (2023-08-10)
-------------------

- Added the process_by_group keyword to stages to fix a bug that wouldn't allow grouping only by instrument
- Updated the logging scheme
- Ack tasks late so that they may be re-queued in the event of a worker shutdown a la kubernetes

1.11.0 (2023-08-10)
-------------------

- Added optional dark temperature scaling

1.10.1 (2023-05-31)
-------------------

- We now silently fix fits errors that can be repaired automatically

1.10.0 (2023-02-15)
------------------

- Add support for 'READNOISE' frames, which seed the initial pixel-to-pixel uncertainties for a camera

1.9.9 (2022-08-22)
------------------

- We now reject flat field frames that have too low of signal to noise.

1.9.8 (2022-04-14)
------------------

- Changed add_bpm function to take any calibration file, renamed to add_super_calibration

1.9.7 (2022-04-07)
------------------

- Updates to use OpenSearch

1.9.6 (2022-02-25)
------------------

- Bugfix to propagate headers in data table objects

1.9.5 (2022-02-23)
------------------

- Minor fixes for new ingester lib (3.0.4)

1.9.4 (2022-02-22)
------------------

- Minor fixes for new ingester lib (3.0.3)

1.9.3 (2022-02-15)
------------------

- Minor fixes for new ingester lib (3.0.1)

1.9.2 (2022-02-10)
------------------

- Update for new major version of ingester lib

1.9.1 (2022-02-09)
------------------

- Fixes to python 3.10 compatibility

1.9.0 (2022-02-07)
------------------

- Upgraded tests to include newer versions of python up to 3.10

1.8.0 (2022-02-01)
------------------

- Fixed archive call when no auth token is included.

1.7.3 (2022-01-28)
------------------

- Add OBJECT logging tag to pointing test so it can be filtered in Elasticsearch

1.7.2 (2022-01-12)
------------------

- Bugfix to read in non-fpacked files

1.7.1 (2022-01-11)
------------------

- Lowered the patch size to use on cosmic ray detection because it was taking too much memory

1.7.0 (2021-11-29)
------------------

- Added cosmic ray detection to processing stages. Cosmic rays are marked as bit 4 in the masks.

1.6.0 (2021-11-01)
------------------

- Added Full-Width Tenth Maximum statistics
- We now calculate the FWHM using contours rather than using the shape parameters from SEP (which were strongly correlated with flux.)

1.5.7 (2021-10-20)
------------------

- Fix to work with gaia-astrometry-service version 0.6.0
- Add filename to catalog payload
- Remove reference to solve ID

1.5.6 (2021-10-18)
------------------

- Increased the buffer size for SEP
- Minor bugfixes

1.5.5 (2021-10-05)
------------------

- Configure celery tasks to automatically retry in-progress tasks in the case of a container failure or scale-down

1.5.4 (2021-09-21)
------------------

- Add more granular error handling for fitting photometry

1.5.3 (2021-09-21)
------------------

- Additional fixes for photometric calibrations

1.5.2 (2021-09-16)
------------------

- Fix for photometric calibration for images with no WCS solution

1.5.1 (2021-09-14)
------------------

- Fix for photometric catalog service URL

1.5.0 (2021-09-13)
------------------

- Added ccd temperature as a matching criteria for super darks.

1.4.0 (2021-09-13)
------------------

- Added photometric calibration in the g, r, i, and z filters using the ATLAS-REFCAT2 catalog.

1.3.6 (2021-09-13)
------------------

- Added a limit to the 200 brightest sources to be sent to the astrometry service to keep the service from timing out.

1.3.5 (2021-08-02)
------------------

- Added new public LCO standard observation proposals to settings

1.3.4 (2021-06-21)
------------------

- Restriped arrays to be accessed in row-major order when stacking to improve performance.

1.3.3 (2021-05-26)
------------------

- Add EXPERIMENTAL obstype to list of supported obstypes.

1.3.2 (2021-05-24)
------------------

- Add custom celery task queue routing.

1.3.1 (2021-05-24)
------------------

- Fix bug where reduction would fail if image catalog did not exist.

1.3.0 (2021-04-26)
------------------

- Upgraded infrastructure on how data products are saved/stored for downstream users.

1.2.1 (2021-04-08)
------------------

- Upgrade to ocs-ingester 2.3.0, which adds the ability to ingest data products of
  arbitrary type to an OCS Science Archive

1.2.0 (2021-04-04)
------------------

- Added the option to losslessly compress fits extensions.

1.1.4 (2020-03-23)
-------------------

- Update to use OCS Ingester 2.2.6, with fixes for NRES data products.

1.1.3 (2020-02-23)
-------------------

- Move public CI from Travis to GitHub Actions

1.1.2 (2020-01-14)
-------------------

- Update to use OCS Ingester version 2.2.5

1.1.1 (2020-12-17)
-------------------

- Add documentation and example configuration to helm chart
- Fix bug where raw data settings would not properly default if
  environment variables were not set

1.1.0 (2020-11-30)
-------------------

- Remove dependence on astropy-helpers for building and packaging
- Changes for AWS deployment of BANZAI-Imaging

1.0.6 (2020-08-13)
-------------------

- Add helm chart and development kubernetes deployment

1.0.5 (2020-07-17)
-------------------

- Changed format of multi-amplifier OVERSCAN keyword to be more FITS compliant

1.0.4 (2020-07-16)
-------------------

- Add MuSCAT Data to end-to-end tests
- Fix gain normalization bug, where the gain header keywird was not adjusted properly upon image
normalization.
- Fix bug which caused OVERSCAN keyword to be discarded for multi-amplifier frames.

1.0.3 (2020-07-13)
-------------------

- Adjust to new ConfigDB structure which uses multiple science cameras
per instrument.

1.0.2 (2020-07-13)
-------------------

- Fix for sqlalchemy DB connections not getting cleaned up

1.0.1 (2020-07-13)
-------------------

- Add latitude, longitude and elevation to site database model.

1.0.0 (2020-06-23)
-------------------

- Bump to new major version. Reduced images now include uncertainties.

0.29.0 (2020-03)
-------------------

- Refactored Image class. Cleaned up a lot of plumbing code

0.28.9 (2020-03-18)
-------------------

- Fix master calibration image selection to not use frames marked as bad.

0.28.8 (2020-03-09)
-------------------

- Upgrade ingester lib version to address OpenTSDB default HTTP port issue.
- Fix EXPTIME to be a float, rounded to 6 digits.

0.28.7 (2020-03-05)
-------------------

- Explicitly truncate exposure time to 6 decimal places, since the Archive API will not accept EXPTIME values with more decimal places.

0.28.6 (2020-03-02)
-------------------

- Update retrieving individual calibration image records to exclude master calibrations.
  In some cases, manual stacking of masters was picking up old master calibrations and including
  them in new master cals.

0.28.5 (2020-02-18)
-------------------

- Update lco-ingester version to 2.1.11 to add extra metrics tag.

0.28.4 (2020-02-12)
-------------------

- Add initial crosstalk coefficients for fa19

0.28.3 (2020-02-11)
-------------------

- Fixes for ChunkedEncodingErrors when downloading files from s3:
- Add retry and exponential backoff to s3 file downloading
- Add `stream=True` flag to `requests.get()` call when downloading from s3
- Adds dependency on tenacity==6.0.0 for retry logic

0.28.2 (2020-02-06)
-------------------

- Fix for parsing RLEVEL from archived_fits message
- Fix for metrics collection

0.28.1 (2020-01-27)
-------------------

- Update lco-ingester to latest version (2.1.9)

0.28.0 (2020-01-23)
-------------------

- Migrate BANZAI to be compatible with s3. Frames will now be downloaded from the LCO Archive, and posted
  directly to the ingester, bypassing LCO's `/archive` machine.

0.27.6 (2020-01-13)
-------------------

- Update celery task visibility timeout to 24h to avoid re-scheduling stacking tasks that do not complete within an hour.
  This addresses the issue of creating multiple calibration stacks within seconds of each other.
- <https://docs.celeryq.dev/en/latest/getting-started/backends-and-brokers/redis.html>

0.27.5 (2019-12-11)
-------------------

- Change ra, dec parsing to default to CRVAL header keywords. Ref. Redmine issue #1104.

0.27.4 (2019-11-13)
-------------------

- Fix for parsing instruments with empty string codes from ConfigDB

0.27.3 (2019-11-04)
-------------------

- Fix for retrieving correct number of calibration blocks from observation portal.

0.27.2 (2019-11-01)
-------------------

- Fixes for celerybeat scheduling of calibration stacking checks

0.27.1 (2019-10-30)
-------------------

- Update scheduling of calibration stacking to use observation portal, as lake is being retired.

0.27.0 (2019-07-25)
-------------------

- Refactored configuration management to make it possible to override by BANZAI-NRES

0.26.8 (2019-08-06)
-------------------

- Add ability to automatically reduce data from instruments in STANDBY state.

0.26.7 (2019-07-24)
-------------------

- Fixed a typo in the photometry stage

0.26.6 (2019-07-23)
-------------------

- We now do not include sources with a NaN FWHM in the catalogs.

0.26.5 (2019-07-22)
-------------------

- Bug fix for ignore schedulability in call to need_to_process inside of process_image

0.26.4 (2019-07-19)
-------------------

- Fix for uncaught exceptions in astrometry stage

0.26.3 (2019-07-17)
-------------------

- Updates end-to-end tests to mock the lake

0.26.2 (2019-07-11)
-------------------

- Fixes for WCSERR keyword population

0.26.1 (2019-06-25)
-------------------

- Fixes for bad pixel masks.
- If a frame causes an uncaught exception, stop the reduction

0.26.0 (2019-06-17)
-------------------

- Fixes for named readout deployment

0.25.0 (2019-06-14)
-------------------

- Added name instrument table to support NRES

0.24.0 (2019-06-06)
-------------------

- Added support for named configuration modes

0.23.3 (2019-06-04)
-------------------

- Added an explicit check to make sure the exposure time is not zero in dark frames before stacking.

0.23.2 (2019-05-22)
-------------------

- Made broker-url a required argument for all console entry points

0.23.1 (2019-05-21)
-------------------

- Fixed a bug in stacking master calibrations from the command line.
- Fixed logging format to conform to LCO standard format and to not be overridden by celery
- Fixed a bug that would use calibration frames to stack even if they were marked as bad

0.23.0 (2019-05-08)
-------------------

- Changed license from BSD to GPLv3, the standard LCO license

0.22.0 (2019-05-05)
-------------------

- Significant refactor to how BANZAI runs. BANZAI now runs via celery tasks.
- Calibration stacking is now scheduled by checking the Lake for calibration
  blocks.

0.21.0 (2019-03-25)
-------------------

- Significant refactor to the pipeline context and settings files. We have now
  split settings that are static into the settings file and settings that can
  change at runtime into the "runtime context". This is in preparation for
  running a task queue (e.g. dramatiq).

0.20.1 (2019-03-14)
-------------------

- Fixed bug where gaia astrometry service solve failure was not handled properly

0.20.0 (2019-03-11)
-------------------

- Configure pipeline to use GAIA-Astrometry.net service for WCS solves.

0.19.4 (2019-03-05)
-------------------

- We no longer overwrite all SATURATE vales for the 0.4m telescopes. We now only use the
  defaults if the value is missing or 0. We also set/check MAXLIN to the same value.
- Require enclosure and telescope for instrument query
- Avoid trying to reduce files that don't have fits extension in filename
- Added entrypoint to update instruments table in database
- Removed defunct entrypoint to reduce night by site

0.19.3 (2019-02-13)
-------------------

- Fixed bug where master calibrations had wrong daydir in filename

0.19.2 (2019-02-12)
-------------------

- Bugfix in parsing arguments for the real-time processing

0.19.1 (2019-02-11)
-------------------

- Removed `'epoch'` from list of parameters to check for image
  homogeneity
- Changed how image homogeneity is checked so that pipeline does
  not continue to run after check fails
- Refactored "preview" to "realtime" processing so that reduced files are placed in
  the correct directories

0.19.0 (2019-02-07)
-------------------

- The `Stage` class and its inheritors have been changed to only process
  one frame at a time
- Stages that require multiple frames (i.e. the calibration
  stackers) now inherit from the distinct `MultiFrameStage` class

0.18.4 (2019-02-07)
-------------------

- Moved the function that adds quality control information to ElasticSearch
  outside of Stage class and to the quality control utils

0.18.3 (2019-02-05)
-------------------

- Fixed query for master calibration to work even when block start
  time is null

0.18.2 (2019-02-01)
-------------------

- Added a catch for N/A in fits header dates
- Fixed a log message bug that causes a crash when a frame reduction fails

0.18.1 (2019-01-31)
-------------------

- Breaking typo in Preview Pipeline removed

0.18.0 (2019-01-29)
-------------------

- Calibration stacking is now separate from data reduction. Individual
  calibration frames are reduced and added to the database. The stacking
  method then queries the database using a range of dates to determine
  which frames should be stacked.
- It is now possible to mark frames as good or bad in the database
- Individual calibration frames for which a previous good master to
  perform a comparison against does not exist are marked as bad

0.17.2 (2019-01-24)
-------------------

- Increased the character limit of string columns in the database

0.17.1 (2019-01-23)
-------------------

- Added a creation date column to the `CalibrationImage` table

0.17.0 (2019-01-21)
-------------------

- Refactored settings.py to make it possible to override for BANZAI-NRES
- Various refactors and generalizations, like FRAME_CLASS that can be overridden by BANZAI-NRES

0.16.0 (2018-12-11)
-------------------

- Significant changes made to the database structure:
  - The `PreviewImage` table has been renamed to `ProcessedImage`
  - The `Telescope` table has been renamed to `Instrument`; the `instrument`
    column is now `camera`; and the `camera_type` column is now `type`
  - `enclosure` and `telescope` columns have been added to the `Instrument` table
  - The `BadPixelMask` table has been removed, and BPMs are now located in the
    `CalibrationImage` table as type `BPM`
  - In the `CalibrationImage` table, `dayobs` has been changed to `dateobs` and
    provides the date and time the observation took place; `telescope_id` has
    been renamed to `instrument_id`; an `is_master` column has been added;
    a JSON formatted `attributes` column is now used to store parameters such
    as `ccdsum` and `filter` which no longer have their own dedicated columns;
    and an `is_bad` column has been added to mark bad calibration frames
- To reflect the name change of the `Telescope` table to `Instrument`, all
  `telescope` instances are now named `intrument`
- All calibration frames (individual and master) are saved to the
  `CalibrationImage` table
- The naming scheme for master calibration files has been changed from:

  ```text
  {cal_type}_{instrument}_{epoch}_bin{bin}_{filter}.fits
  ```

  to:

  ```text
  {site}{telescope}-{camera}-{epoch}-{cal_type}-bin{bin}-{filter}.fits
  ```

- Functionality for migrating from an old format to a new format database has
  been added to `/banzai/utils/db_migration.py`

0.15.1 (2018-12-05)
-------------------

- Fixed AppplyCalibration class to still use group_by (broken since 0.14.1)
- Fixed typo that broke preview pipeline in 0.15.0

0.15.0 (2018-12-05)
-------------------

- Restructured settings to be an abstract class
- Methods in main.py must now specify which version of settings to use
- All parameters from settings are now added to the pipeline context

0.14.4 (2018-11-28)
-------------------

- Fixed stages to return empty image list if an exception occured
- Fixed small logging typos

0.14.3 (2018-11-27)
-------------------

- Added catch to any logger errros to avoid crashing pipeline in case of logging
  message typos
- Fixed a logging message typo in image_utils

0.14.2 (2018-11-26)
-------------------

- If telescope isn't found in the database, parameters are populated from image header
- Fixed BPM filename header keyword check in BPM stage
- Fixed logging call in stages.py when image list is empty
- Fixed logging call in create_master_calibration_header when keyword cannot be added

0.14.1 (2018-11-13)
-------------------

- Added full traceback of uncaught exceptions to the logs
- Removed group_by_attributes property fom all stages except CalibrationMaker
- Added master_selection_criteria property to CalibrationComparer

0.14.0 (2018-11-13)
-------------------

- Refactored bias, dark, and flat makers to use a common superclass to remove
  code duplication.

0.13.0 (2018-11-12)
-------------------

- Refactored pipeline context so that we can subclass image types for BANZAI NRES.
- Fixed bug (introduced in 0.11.3) where reduce night would
  only reduce data from a single telescope per site

0.12.1 (2018-11-08)
-------------------

- Refactored group_by_keywords to be group_by_attributes
- Images are now grouped by Image attributes rather than header keywords.

0.12.0 (2018-11-08)
-------------------

- Refactored BPM read-in and addition to occur in BPM stage instead of
  during image read-in
- Cast rlevel to an integer in command line arguments

0.11.3 (2018-11-07)
-------------------

- Refactored calibration-related stages into their own module
- Moved stage and image parameters from main to settings

0.11.2 (2018-11-01)
-------------------

- Fixed a bug in calling reduce_night
- Added back the ability to process individual science frames rather than a full directory.

0.11.1 (2018-10-31)
-------------------

- Fixed bug where preview mode was not set to true when running preview pipeline

0.11.0 (2018-10-30)
-------------------

- Added command-line option to ignore telescope schedulability requirement

0.10.0 (2018-10-25)
-------------------

- Refactored how the pipeline context object works:
  - The pipeline context object is now immutable
  - The pipeline context object now has sensible defaults for the standard parameters.
  - Future parameters can be added to the pipeline context without requiring banzai core to edited.

0.9.12 (2018-10-15)
-------------------

- Created new logger class to add image-specific info to logging tags
- Updated table to HDU conversion to use astropy's built in function.

0.9.11 (2018-10-02)
-------------------

- Added support for more tables to be associated with images (catalogs, etc.)
- Removed wavelet convolution from pattern noise QC check algorithm
- Modified photometry unit names to prevent astropy fits standard warnings
- Added pyyaml pacakge requirement to prevent warnings due to photometry tables
  having description columns

0.9.10 (2018-09-13)
-------------------

- Changed how the filters for camera classes are plumbed

0.9.9 (2018-09-11)
------------------

- Added filters to only reduce imaging files. These can be overridden for the FLOYDS and NRES pipelines.

0.9.8 (2018-08-30)
------------------

- Refactored exceptions for missing bad pixel masks
- Added fallback check to search the TELESCOP keyword in the configdb (necessary for NRES)
- Added override to the bad pixel mask requirement
- Integrated e2e testing
  - This test must be ignored when running pytest locally by using the option "-m 'not e2e'"
- Modified pattern noise QC check to ignore large-scale pattern features
- Added try/catch blocks to fail more gracefully if images are the incorrect size

0.9.7 (2018-08-22)
------------------

- Modified pattern noise QC check to reduce false positives
- Enabled rejection of bias and dark frames when creating masters
- Pinned pytest due to recursion depth issue
- Bias level subtractor now subtracts the mean of the images rather than the value from previous masters.

0.9.6 (2018-07-23)
------------------

- Added functions to check whether image is 3d, and to extract central portion of image
- Updated Read the Docs

0.9.5 (2018-06-11)
------------------

- Fixed header checker
- Fixed typo in master dark comparison equation

0.9.4 (2018-05-17)
------------------

- Fixed a bug that would stop preview frames from being retried if they failed even once.
- Hotfix to remove double division by exposure time when creating master darks
- Fixed bug that prevented calibration comparison being run on skyflats
- Fixed image class null case

0.9.3 (2018-05-10)
------------------

- Hotfix (temporary until pattern noise and calibration comparer parameters are
  tuned to avoid false positives)
  - No longer removes images that fail pattern noise test
  - Bias comparer no longer run in master bias creator

0.9.2 (2018-05-08)
------------------

- Standardized elasticsearch field names

0.9.1 (2018-05-07)
------------------

- Minor bugfix

0.9.0 (2018-05-07)
------------------

- Add comparison stages for calibration frames
  - Master calibration frames now go through the preview pipeline
  - Each new calibration is compared to the most recent master frame
      which should alert us if the camera is having issues
- Refactored the Stage class to include quality control helpers

0.8.1 (2018-04-24)
------------------

- Upgraded to newest version of the astropy package template
- Added continuous integration in Jenkins
- Now only Python 3 compatible as we use astropy 3.0

0.8.0 (2018-04-23)
------------------

- Stable version with many bugfixes
- Last Python 2 compatible release
- Last commit before many new quality control tests

0.7.9 (2016-03-25)
------------------

- Initial Release
