"""Survey export records and equal-weight semester rating means."""

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from statistics import mean
from typing import Literal, Protocol

SeasonType = Literal["FALL", "SPRING"]




class RatingAnswer(Protocol):
    project_pk: str
    ratee_pk: str
    question_key: str
    round_id: str
    respondent_pk: str
    value: Literal[1, 2, 3] | None


@dataclass(frozen=True)
class SemesterRatingMean:
    mean: float
    respondent_count: int
    rounds_counted: int


def semester_rating_means(
    answers: Iterable[RatingAnswer],
) -> dict[tuple[str, str, str], SemesterRatingMean]:
    """Aggregate one semester's answers by project, ratee, and question."""
    ratings = defaultdict(lambda: defaultdict(list))
    respondents = defaultdict(set)
    for answer in answers:
        if answer.value is None:
            continue
        key = (answer.project_pk, answer.ratee_pk, answer.question_key)
        ratings[key][answer.round_id].append(answer.value)
        respondents[key].add(answer.respondent_pk)

    return {
        key: SemesterRatingMean(
            mean=mean(mean(values) for values in rounds.values()),
            respondent_count=len(respondents[key]),
            rounds_counted=len(rounds),
        )
        for key, rounds in ratings.items()
    }
