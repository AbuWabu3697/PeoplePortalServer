"""Fetch and persist one semester of survey responses."""

from dataclasses import dataclass
from datetime import datetime, timezone

from dagster import AssetExecutionContext, Config, asset
from pydantic import Field

from ..people_portal import PeoplePortalClient, SurveyExport
from ..storage import PostgresResource
from ..survey import SeasonType


class SurveySeasonConfig(Config):
    season_type: SeasonType
    season_year: int = Field(ge=1000, le=9999)


@dataclass(frozen=True)
class RetrievedSurveys:
    season_type: SeasonType
    season_year: int
    retrieved_at: datetime
    export: SurveyExport


@asset(group_name="surveys")
def survey_responses(config: SurveySeasonConfig, people_portal: PeoplePortalClient) -> RetrievedSurveys:
    retrieved_at = datetime.now(timezone.utc)
    export = people_portal.get_survey_responses(config.season_type, config.season_year)
    return RetrievedSurveys(config.season_type, config.season_year, retrieved_at, export)


@asset(group_name="surveys")
def persist_survey_responses(
    context: AssetExecutionContext,
    postgres: PostgresResource,
    survey_responses: RetrievedSurveys,
) -> None:
    snapshot = survey_responses
    rounds = [
        (row.round_id, snapshot.season_type, snapshot.season_year, row.month,
         row.opens_at, row.closes_at, row.status, snapshot.retrieved_at)
        for row in snapshot.export.rounds
    ]
    answers = [
        (row.response_id, row.question_key, row.round_id, row.project_pk,
         row.respondent_pk, row.respondent_role, row.ratee_pk, row.ratee_role,
         row.value, row.submitted_at, snapshot.retrieved_at)
        for row in snapshot.export.responses
    ]
    postgres.ensure_schema()
    with postgres.connect() as connection, connection.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO horizon_gt_features.survey_rounds AS current_round (
                round_id, season_type, season_year, month, opens_at, closes_at, status, retrieved_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (round_id) DO UPDATE SET
                opens_at = EXCLUDED.opens_at,
                closes_at = EXCLUDED.closes_at,
                status = EXCLUDED.status,
                retrieved_at = EXCLUDED.retrieved_at
            WHERE current_round.retrieved_at <= EXCLUDED.retrieved_at
            """,
            rounds,
        )
        cursor.executemany(
            """
            INSERT INTO horizon_gt_features.survey_answers AS current_answer (
                response_id, question_key, round_id, project_pk, respondent_pk,
                respondent_role, ratee_pk, ratee_role, value, submitted_at, retrieved_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (response_id, question_key) DO UPDATE SET
                value = EXCLUDED.value,
                retrieved_at = EXCLUDED.retrieved_at
            WHERE current_answer.retrieved_at <= EXCLUDED.retrieved_at
            """,
            answers,
        )
    context.add_output_metadata({"round_count": len(rounds), "answer_count": len(answers)})
