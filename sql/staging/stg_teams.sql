CREATE OR REPLACE TABLE
    `wfi-football-data-pipeline.wfi_staging.stg_teams`
AS

SELECT
    id AS team_id,
    NULLIF(TRIM(name), '') AS team_name,
    NULLIF(TRIM(shortName), '') AS short_name,
    NULLIF(TRIM(tla), '') AS team_code,
    NULLIF(TRIM(crest), '') AS crest_url,
    NULLIF(TRIM(website), '') AS website,
    NULLIF(TRIM(address), '') AS address,
    NULLIF(TRIM(venue), '') AS venue,
    NULLIF(TRIM(clubColors), '') AS club_colors,
    lastUpdated AS last_updated

FROM
    `wfi-football-data-pipeline.wfi_raw.raw_teams`

WHERE
    id IS NOT NULL

QUALIFY
    ROW_NUMBER() OVER (
        PARTITION BY id
        ORDER BY lastUpdated DESC
    ) = 1;