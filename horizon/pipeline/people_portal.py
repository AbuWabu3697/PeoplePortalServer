"""Service client for the People Portal survey export."""

from datetime import datetime
from typing import Literal

import httpx
from dagster import ConfigurableResource
from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel

from .config import PipelineConfigError
from .survey import SeasonType

SurveyRole = Literal["engineer", "tech_lead", "project_lead"]


class SurveyRecord(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class SurveyRound(SurveyRecord):
    round_id: str
    month: str
    opens_at: datetime
    closes_at: datetime
    status: Literal["scheduled", "open", "closed"]


class SurveyAnswer(SurveyRecord):
    response_id: str
    question_key: str
    round_id: str
    project_pk: str
    respondent_pk: str
    respondent_role: SurveyRole
    ratee_pk: str
    ratee_role: SurveyRole
    value: Literal[1, 2, 3] | None
    submitted_at: datetime


class SurveyExport(SurveyRecord):
    survey_version: str
    rounds: list[SurveyRound]
    responses: list[SurveyAnswer]


class PeoplePortalClient(ConfigurableResource):
    base_url: str | None = None
    service_token: str | None = Field(default=None, repr=False)

    def get_survey_responses(self, season_type: SeasonType, season_year: int) -> SurveyExport:
        if not self.base_url or not self.service_token:
            raise PipelineConfigError("Set HORIZON_PEOPLEPORTAL_URL and HORIZON_PEOPLEPORTAL_TOKEN.")
        with httpx.Client(timeout=30.0, follow_redirects=False) as client:
            response = client.get(
                f"{self.base_url.rstrip('/')}/api/horizon/survey-responses",
                params={"seasonType": season_type, "seasonYear": season_year},
                headers={"Authorization": f"Bearer {self.service_token}"},
            )
            response.raise_for_status()
            return SurveyExport.model_validate_json(response.content)
