CREATE OR REPLACE TABLE
    `wfi-football-data-pipeline.wfi_staging.stg_standings`
AS

SELECT
    NULLIF(TRIM(raw_standings.`group`), '') AS group_name,
    NULLIF(TRIM(raw_standings.stage), '') AS stage,
    NULLIF(TRIM(raw_standings.type), '') AS standing_type,

    standing.position AS position,

    standing.team.id AS team_id,
    NULLIF(TRIM(standing.team.name), '') AS team_name,
    NULLIF(TRIM(standing.team.shortName), '') AS short_name,
    NULLIF(TRIM(standing.team.tla), '') AS team_code,
    NULLIF(TRIM(standing.team.crest), '') AS crest_url,

    standing.playedGames AS played_games,
    NULLIF(TRIM(standing.form), '') AS form,
    standing.won AS won,
    standing.draw AS draw,
    standing.lost AS lost,
    standing.points AS points,
    standing.goalsFor AS goals_for,
    standing.goalsAgainst AS goals_against,
    standing.goalDifference AS goal_difference

FROM
    `wfi-football-data-pipeline.wfi_raw.raw_standings` AS raw_standings

CROSS JOIN
    UNNEST(raw_standings.table) AS standing

WHERE
    standing.team.id IS NOT NULL;

