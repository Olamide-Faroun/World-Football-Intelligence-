CREATE OR REPLACE TABLE
  `wfi-football-data-pipeline.wfi_gold.gold_competition_summary`
AS

WITH finished_matches AS (

    SELECT
        competition_id,
        competition_name,
        home_team_id,
        away_team_id,
        home_goals,
        away_goals,
        total_goals,
        match_winner

    FROM
        `wfi-football-data-pipeline.wfi_staging.stg_matches`

    WHERE
        match_status = 'FINISHED'
        AND home_goals IS NOT NULL
        AND away_goals IS NOT NULL
),

team_participation AS (

    SELECT
        competition_id,
        competition_name,
        home_team_id AS team_id
    FROM finished_matches

    UNION DISTINCT

    SELECT
        competition_id,
        competition_name,
        away_team_id AS team_id
    FROM finished_matches
),

team_counts AS (

    SELECT
        competition_id,
        competition_name,
        COUNT(DISTINCT team_id) AS unique_teams

    FROM team_participation

    GROUP BY
        competition_id,
        competition_name
),

competition_stats AS (

    SELECT
        competition_id,
        competition_name,

        COUNT(*) AS total_matches,

        SUM(total_goals) AS total_goals,

        ROUND(
            AVG(total_goals),
            2
        ) AS average_goals_per_match,

        COUNTIF(match_winner = 'HOME_TEAM') AS home_wins,

        COUNTIF(match_winner = 'AWAY_TEAM') AS away_wins,

        COUNTIF(match_winner = 'DRAW') AS draws,

        COUNTIF(match_winner IN ('HOME_TEAM', 'AWAY_TEAM')) AS decisive_matches,

        MAX(total_goals) AS highest_goals_in_single_match

    FROM finished_matches

    GROUP BY
        competition_id,
        competition_name
)

SELECT
    cs.competition_id,
    cs.competition_name,

    tc.unique_teams,

    cs.total_matches,
    cs.total_goals,
    cs.average_goals_per_match,

    cs.home_wins,
    cs.away_wins,
    cs.draws,
    cs.decisive_matches,

    cs.highest_goals_in_single_match,

    ROUND(SAFE_DIVIDE(cs.draws, cs.total_matches) * 100, 2) AS draw_percentage,

    ROUND(SAFE_DIVIDE(cs.decisive_matches, cs.total_matches) * 100, 2) AS decisive_match_percentage

FROM competition_stats AS cs

LEFT JOIN team_counts AS tc
    ON cs.competition_id = tc.competition_id

ORDER BY
    cs.competition_name;