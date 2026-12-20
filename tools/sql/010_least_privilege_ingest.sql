/*
  SOW-04 - least-privilege access for OdIsiIngestService

  Creates role odisi_ingest_writer with only what the service uses:
    OdIsiLiveVector       SELECT, INSERT, UPDATE   (live upsert, debug endpoint read)
    OdIsiChannelHistory   SELECT, INSERT           (IF NOT EXISTS check + insert)
    IngesterStatus        SELECT, INSERT, UPDATE   (heartbeat upsert)
    IngesterChannelStats  INSERT                   (quality metrics)
  and adds the service's Windows identity to it.

  Run with sqlcmd (or SSMS in SQLCMD mode), for example:
    sqlcmd -S localhost -E -i 010_least_privilege_ingest.sql -v IngestLogin="NT SERVICE\OdIsiIngestService"

  IngestLogin = the account the Windows service runs as. Check with:
    sc qc OdIsiIngestService      (SERVICE_START_NAME)
  Recommended: the per-service virtual account "NT SERVICE\OdIsiIngestService".
  If it is LocalSystem, the login is "NT AUTHORITY\SYSTEM"; confirm that login is not sysadmin.

  This script grants access; it does not remove existing broader rights.
  Removing broader rights is a separate, approved cutover step with a smoke test.
  Rollback: 011_rollback_least_privilege_ingest.sql
*/
USE OIL_TANK;
GO

IF DATABASE_PRINCIPAL_ID(N'odisi_ingest_writer') IS NULL
  CREATE ROLE odisi_ingest_writer AUTHORIZATION dbo;
GO

GRANT SELECT, INSERT, UPDATE ON dbo.OdIsiLiveVector     TO odisi_ingest_writer;
GRANT SELECT, INSERT         ON dbo.OdIsiChannelHistory TO odisi_ingest_writer;
GRANT SELECT, INSERT, UPDATE ON dbo.IngesterStatus      TO odisi_ingest_writer;
IF OBJECT_ID(N'dbo.IngesterChannelStats', N'U') IS NOT NULL
  GRANT INSERT ON dbo.IngesterChannelStats TO odisi_ingest_writer;
GO

IF SUSER_ID(N'$(IngestLogin)') IS NULL
  CREATE LOGIN [$(IngestLogin)] FROM WINDOWS WITH DEFAULT_DATABASE = OIL_TANK;
GO

IF DATABASE_PRINCIPAL_ID(N'$(IngestLogin)') IS NULL
  CREATE USER [$(IngestLogin)] FOR LOGIN [$(IngestLogin)];
GO

ALTER ROLE odisi_ingest_writer ADD MEMBER [$(IngestLogin)];
GO

-- Evidence for SOW-04: effective permissions of the role
SELECT dp.name AS principal, o.name AS object_name, p.permission_name, p.state_desc
FROM sys.database_permissions p
JOIN sys.database_principals dp ON dp.principal_id = p.grantee_principal_id
LEFT JOIN sys.objects o ON o.object_id = p.major_id
WHERE dp.name = N'odisi_ingest_writer'
ORDER BY o.name, p.permission_name;

-- Server roles held by the login (should be none besides public)
SELECT r.name AS server_role
FROM sys.server_role_members m
JOIN sys.server_principals r ON r.principal_id = m.role_principal_id
JOIN sys.server_principals l ON l.principal_id = m.member_principal_id
WHERE l.name = N'$(IngestLogin)';
GO
