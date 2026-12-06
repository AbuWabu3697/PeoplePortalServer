from types import SimpleNamespace
from unittest import TestCase

from pipeline.survey import SemesterRatingMean, semester_rating_means


class SemesterRatingMeansTest(TestCase):
    def test_excludes_na_and_weights_rounds_equally(self):
        def answer(round_id, respondent, value, question="guidance", project="project"):
            return SimpleNamespace(
                round_id=round_id,
                respondent_pk=respondent,
                value=value,
                question_key=question,
                project_pk=project,
                ratee_pk="lead",
            )

        results = semester_rating_means([
            answer("nov", "a", 1),
            answer("nov", "b", 1),
            answer("dec", "a", 3),
            answer("dec", "c", None),
            answer("jan", "d", None),
            answer("nov", "a", None, question="design"),
            answer("dec", "c", 3, project="other"),
        ])
        self.assertEqual(results, {
            ("project", "lead", "guidance"): SemesterRatingMean(2, 2, 2),
            ("other", "lead", "guidance"): SemesterRatingMean(3, 1, 1),
        })

    def test_no_answers(self):
        self.assertEqual(semester_rating_means([]), {})
