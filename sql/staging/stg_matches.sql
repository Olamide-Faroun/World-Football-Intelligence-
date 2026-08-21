CREATE OR REPLACE TABLE
  `wfi-football-data-pipeline.wfi_staging.stg_matches`
AS

SELECT
    id AS match_id,
    
    competition.id AS competition_id,
    competition.name AS competition_name,
    competition.code AS competition_code,
    
    season.id AS season_id,
    SAFE_CAST(season.startDate AS DATE) AS season_start_date,
    SAFE_CAST(season.endDate AS DATE) AS season_end_date,
    season.currentMatchday AS season_current_matchday,


    SAFE_CAST(utcDate AS TIMESTAMP) AS match_datetime_utc,
    status AS match_status,
    stage,
    matchday,
    `group` AS group_name,


    homeTeam.id AS home_team_id,
    homeTeam.name AS home_team_name,
    homeTeam.shortName AS home_team_short_name,
    homeTeam.tla AS home_team_tla,

    
    awayTeam.id AS away_team_id,
    awayTeam.name AS away_team_name,
    awayTeam.shortName AS away_team_short_name,
    awayTeam.tla AS away_team_tla,

   
    score.winner AS match_winner,
    score.duration AS match_duration,
    score.fullTime.home AS home_goals,
    score.fullTime.away AS away_goals,

    COALESCE(score.fullTime.home, 0)
    + COALESCE(score.fullTime.away, 0) AS total_goals,
    
    score.halfTime.home AS half_time_home_goals,
    score.halfTime.away AS half_time_away_goals,

   
    SAFE_CAST(lastUpdated AS TIMESTAMP) AS last_updated

FROM
    `wfi-football-data-pipeline.wfi_raw.raw_matches`

WHERE
    id IS NOT NULL;