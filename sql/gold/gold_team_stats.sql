CREATE OR REPLACE TABLE
  `wfi-football-data-pipeline.wfi_gold.gold_team_statistics`
AS

WITH team_matches AS (

    
    SELECT
        competition_id,
        competition_name,
        home_team_id AS team_id,
        home_team_name AS team_name,

        home_goals AS goals_for,
        away_goals AS goals_against,

        CASE
            WHEN home_goals > away_goals THEN 1
            ELSE 0
        END AS win,

        CASE
            WHEN home_goals = away_goals THEN 1
            ELSE 0
        END AS draw,

        CASE
            WHEN home_goals < away_goals THEN 1
            ELSE 0
        END AS loss

    FROM `wfi-football-data-pipeline.wfi_staging.stg_matches`
    WHERE match_status = 'FINISHED'
      AND home_goals IS NOT NULL
      AND away_goals IS NOT NULL

    UNION ALL
    
    SELECT
        competition_id,
        competition_name,
        away_team_id AS team_id,
        away_team_name AS team_name,

        away_goals AS goals_for,
        home_goals AS goals_against,

        CASE
            WHEN away_goals > home_goals THEN 1
            ELSE 0
        END AS win,

        CASE
            WHEN away_goals = home_goals THEN 1
            ELSE 0
        END AS draw,

        CASE
            WHEN away_goals < home_goals THEN 1
            ELSE 0
        END AS loss

    FROM `wfi-football-data-pipeline.wfi_staging.stg_matches`
    WHERE match_status = 'FINISHED'
      AND home_goals IS NOT NULL
      AND away_goals IS NOT NULL
)

SELECT
    competition_id,
    competition_name,
    team_id,
    team_name,

    COUNT(*) AS matches_played,

    SUM(win) AS wins,
    SUM(draw) AS draws,
    SUM(loss) AS losses,

    SUM(goals_for) AS goals_for,
    SUM(goals_against) AS goals_against,

    SUM(goals_for) - SUM(goals_against) AS goal_difference,

    (SUM(win) * 3) + SUM(draw) AS points,

    ROUND(SAFE_DIVIDE(SUM(win), COUNT(*)) * 100, 2) AS win_percentage

FROM team_matches

GROUP BY
    competition_id,
    competition_name,
    team_id,
    team_name

ORDER BY
    competition_name,
    points DESC,
    goal_difference DESC,
    goals_for DESC;