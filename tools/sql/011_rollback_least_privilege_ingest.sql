/*
  Rollback for 010_least_privilege_ingest.sql
    sqlcmd -S localhost -E -i 011_rollback_least_privilege_ingest.sql -v IngestLogin="NT SERVICE\OdIsiIngestService"
  Removes the role membership and the role. The database user and login are left in
  place, because they may have existed before 010 was run; drop them by hand only if
  010 created them.
*/
USE OIL_TANK;
GO

IF DATABASE_PRINCIPAL_ID(N'$(IngestLogin)') IS NOT NULL
   AND IS_ROLEMEMBER(N'odisi_ingest_writer', N'$(IngestLogin)') = 1
  ALTER ROLE odisi_ingest_writer DROP MEMBER [$(IngestLogin)];
GO

IF DATABASE_PRINCIPAL_ID(N'odisi_ingest_writer') IS NOT NULL
  DROP ROLE odisi_ingest_writer;
GO
