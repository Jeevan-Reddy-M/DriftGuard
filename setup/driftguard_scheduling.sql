-- DriftGuard: run the detector and the agent automatically when new files land on the stage.
--
-- What this creates:
--   1. A directory table on the stage, so Snowflake keeps a list of its files.
--   2. A stream on that directory table: it reports each new file once.
--   3. DRIFTGUARD_FILE_QUEUE: the files waiting for DriftGuard, and what happened to each.
--   4. A task graph:  queue new files  ->  run the detector notebook  ->  run the agent notebook.
--
-- Not run by anyone yet. Read it, adjust the names marked CHANGE, and run it as a role that can
-- alter the stage and create streams, tables and tasks in MY_DB.MY_SCHEMA, and that has
-- EXECUTE TASK on the account. Steps marked VERIFY rely on Snowflake features that should be
-- checked on this account before relying on them.
--
-- Flow once running:
--   new file on S3 -> directory table (refreshed: see step 1) -> stream has data
--   -> DRIFTGUARD_QUEUE_NEW_FILES copies the new paths into the queue (this consumes the stream)
--   -> DRIFTGUARD_RUN_DETECTOR runs the detector notebook with 'use_file_queue': it checks every
--      PENDING file, loads the cleared ones, and marks each queue row DONE / ERROR / IGNORED
--   -> DRIFTGUARD_RUN_AGENT runs the agent notebook on the drift events that were logged.
-- If the detector fails part-way, its queue rows stay PENDING and are picked up on the next run.

USE SCHEMA MY_DB.MY_SCHEMA;

-- ------------------------------------------------------------------------------------------
-- 1. Directory table on the stage.
--    The stage is shared (UTILS_SCHEMA.S3_STAGE): enabling a directory table makes Snowflake list
--    every file under it, for all clients. The first refresh can take a while on a large bucket.
--
--    Option A (preferred): refresh automatically from S3 event notifications. After this, run
--    DESC STAGE and point the bucket's event notifications at the directory_notification_channel
--    (an SQS queue ARN). That bucket change is done in AWS. VERIFY that AUTO_REFRESH can be set
--    with ALTER STAGE on this account; if not, the stage has to be recreated with it.
ALTER STAGE MY_DB.UTILS_SCHEMA.S3_STAGE SET DIRECTORY = (ENABLE = TRUE, AUTO_REFRESH = TRUE);
ALTER STAGE MY_DB.UTILS_SCHEMA.S3_STAGE REFRESH;

--    Option B (no S3 event notifications): refresh on a schedule instead. Uncomment, and leave
--    AUTO_REFRESH out of the statement above.
-- CREATE OR REPLACE TASK DRIFTGUARD_REFRESH_STAGE
--   WAREHOUSE = MY_WH
--   SCHEDULE = '5 MINUTE'
-- AS
--   ALTER STAGE MY_DB.UTILS_SCHEMA.S3_STAGE REFRESH;

-- ------------------------------------------------------------------------------------------
-- 2. Stream: new files since the stream was last consumed.
CREATE STREAM IF NOT EXISTS DRIFTGUARD_STAGE_FILES
  ON STAGE MY_DB.UTILS_SCHEMA.S3_STAGE;

-- ------------------------------------------------------------------------------------------
-- 3. Queue. The detector notebook reads PENDING rows and updates them (FILE_QUEUE_TABLE in its
--    configuration). To retry a file, set its STATUS back to 'PENDING'.
CREATE TABLE IF NOT EXISTS DRIFTGUARD_FILE_QUEUE (
    QUEUE_ID       NUMBER AUTOINCREMENT,
    RELATIVE_PATH  VARCHAR,          -- path within the stage, e.g. dw/clients/client_a/accounts/f.csv
    FILE_SIZE      NUMBER,
    LAST_MODIFIED  TIMESTAMP_TZ,
    QUEUED_AT      TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
    STATUS         VARCHAR DEFAULT 'PENDING',   -- PENDING, DONE, ERROR, IGNORED
    OUTCOME        VARCHAR,          -- the detector's outcome: NO_DRIFT, AUTO_HEAL, BLOCKED, ...
    LOAD_STATUS    VARCHAR,          -- LOADED, ALREADY_LOADED, LOAD_FAILED, NOT_LOADED, SKIPPED
    MESSAGE        VARCHAR,
    PROCESSED_AT   TIMESTAMP_LTZ
);

-- ------------------------------------------------------------------------------------------
-- 4. Task graph. The root task checks the stream every 5 minutes; when the stream is empty it
--    does not start, so no warehouse is used and no notebook runs.
CREATE OR REPLACE TASK DRIFTGUARD_QUEUE_NEW_FILES
  WAREHOUSE = MY_WH
  SCHEDULE = '5 MINUTE'
  WHEN SYSTEM$STREAM_HAS_DATA('MY_DB.MY_SCHEMA.DRIFTGUARD_STAGE_FILES')
AS
  INSERT INTO DRIFTGUARD_FILE_QUEUE (RELATIVE_PATH, FILE_SIZE, LAST_MODIFIED)
  SELECT RELATIVE_PATH, SIZE, LAST_MODIFIED
  FROM DRIFTGUARD_STAGE_FILES
  WHERE METADATA$ACTION = 'INSERT'
    AND RELATIVE_PATH ILIKE '%.csv';

-- CHANGE: the names the two notebooks have in Snowflake.
-- VERIFY: EXECUTE NOTEBOOK passing an argument; the detector reads it from sys.argv
--         (its USE_FILE_QUEUE setting). Without it the detector checks the single FILE_NAME.
CREATE OR REPLACE TASK DRIFTGUARD_RUN_DETECTOR
  WAREHOUSE = MY_WH
  AFTER DRIFTGUARD_QUEUE_NEW_FILES
AS
  EXECUTE NOTEBOOK MY_DB.MY_SCHEMA.DRIFT_DETECTION_LAYER('use_file_queue');

CREATE OR REPLACE TASK DRIFTGUARD_RUN_AGENT
  WAREHOUSE = MY_WH
  AFTER DRIFTGUARD_RUN_DETECTOR
AS
  EXECUTE NOTEBOOK MY_DB.MY_SCHEMA.AI_REASONING_AGENT();

-- Tasks are created suspended. Resume the children first, then the root.
ALTER TASK DRIFTGUARD_RUN_AGENT RESUME;
ALTER TASK DRIFTGUARD_RUN_DETECTOR RESUME;
ALTER TASK DRIFTGUARD_QUEUE_NEW_FILES RESUME;
-- (Option B) ALTER TASK DRIFTGUARD_REFRESH_STAGE RESUME;

-- ------------------------------------------------------------------------------------------
-- Checking on it:
--   SELECT * FROM DRIFTGUARD_FILE_QUEUE ORDER BY QUEUED_AT DESC;
--   SELECT * FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY()) WHERE NAME LIKE 'DRIFTGUARD%' ORDER BY SCHEDULED_TIME DESC;
-- Pausing it:
--   ALTER TASK DRIFTGUARD_QUEUE_NEW_FILES SUSPEND;
