ADD JAR /usr/lib/hive-hcatalog/share/hcatalog/hive-hcatalog-core.jar;

SET hive.execution.engine=tez;
SET hive.fetch.task.conversion=more;
SET hive.exec.mode.local.auto=true;
SET hive.vectorized.execution.enabled=true;
SET hive.vectorized.execution.reduce.enabled=true;

USE default;

DROP TABLE IF EXISTS mr_stats;
CREATE EXTERNAL TABLE mr_stats (
    team_id STRING,
    season INT,
    matches_played INT,
    avg_goals_per_match DOUBLE
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
LOCATION '${hiveconf:input_dir3}';

DROP TABLE IF EXISTS teams;
CREATE EXTERNAL TABLE teams (
    team_id STRING,
    name STRING,
    city STRING,
    league STRING,
    coach STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
LOCATION '${hiveconf:input_dir4}'
TBLPROPERTIES ("skip.header.line.count"="1");

DROP TABLE IF EXISTS league_stats_json;
CREATE EXTERNAL TABLE league_stats_json (
    league STRING,
    total_matches BIGINT,
    avg_goals_per_match DOUBLE,
    teams_ranking ARRAY<STRUCT<team_id:STRING, rank_in_league:BIGINT>>
)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '${hiveconf:output_dir6}';

WITH
    TeamData AS (
        SELECT
            t.league,
            s.team_id,
            s.matches_played,
            (s.avg_goals_per_match * s.matches_played) AS total_goals
        FROM
            mr_stats s
        JOIN
            teams t ON s.team_id = t.team_id
        WHERE t.league IS NOT NULL
    ),

    LeagueStats AS (
        SELECT
            league,
            SUM(matches_played) AS total_matches_league,
            SUM(total_goals) / SUM(matches_played) AS avg_goals_per_match_league
        FROM
            TeamData
        GROUP BY
            league
    ),

    TeamRanks AS (
        SELECT
            league,
            team_id,
            matches_played,
            ROW_NUMBER() OVER (PARTITION BY league ORDER BY matches_played DESC) AS rank_in_league
        FROM
            TeamData
    ),

    RankedTeamsArray AS (
        SELECT
            league,
            COLLECT_LIST(
                NAMED_STRUCT('team_id', team_id, 'rank_in_league', BIGINT(rank_in_league))
            ) AS teams_ranking
        FROM
            TeamRanks
        GROUP BY
            league
    )

INSERT INTO league_stats_json
SELECT
    ls.league,
    ls.total_matches_league,
    ls.avg_goals_per_match_league,
    rta.teams_ranking
FROM
    LeagueStats ls
JOIN
    RankedTeamsArray rta ON ls.league = rta.league;