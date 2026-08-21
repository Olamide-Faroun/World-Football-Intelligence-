CREATE OR REPLACE TABLE
  `wfi-football-data-pipeline.wfi_gold.gold_match_results`
AS

SELECT
    match_id,
    competition_id,
    competition_name,

    DATE(match_datetime_utc) AS match_date,
    match_datetime_utc,
    stage,
    matchday,
    group_name,
    match_status,

    home_team_id,
    home_team_name,
    away_team_id,
    away_team_name,

    home_goals,
    away_goals,
    total_goals,

    match_winner,

    CASE
        WHEN home_goals > away_goals THEN 'Home Win'
        WHEN home_goals < away_goals THEN 'Away Win'
        WHEN home_goals = away_goals THEN 'Draw'
        ELSE 'Unknown'
    END AS result,

    CASE
        WHEN home_goals > away_goals THEN home_team_name
        WHEN away_goals > home_goals THEN away_team_name
        ELSE NULL
    END AS winning_team,

    ABS(home_goals - away_goals) AS goal_difference,

    CASE
        WHEN home_goals = away_goals THEN TRUE
        ELSE FALSE
    END AS is_draw,

    CASE
        WHEN total_goals >= 4 THEN TRUE
        ELSE FALSE
    END AS high_scoring_match,

    last_updated

FROM
    `wfi-football-data-pipeline.wfi_staging.stg_matches`

WHERE
    match_status = 'FINISHED'
    AND home_goals IS NOT NULL
    AND away_goals IS NOT NULL

ORDER BY
    match_datetime_utc;