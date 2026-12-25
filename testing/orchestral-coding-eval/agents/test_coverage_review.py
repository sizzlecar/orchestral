import unittest

from coverage_review import apply


class CoverageReviewTests(unittest.TestCase):
    def setUp(self):
        self.report = {
            "criteria": {"control": "mention the assertion"},
            "trials": [
                {"case": "control", "arm": arm, "choice": "review"}
                for arm in ("old", "new")
                for _ in range(5)
            ],
        }
        self.answers = {"a": ["control", "one"], "b": ["control", "two"]}
        self.ids = ["a"] * 6 + ["b"] * 4
        self.labels = {"a": "supported", "b": "pending"}

    def test_identical_text_receives_one_review_but_counts_each_trial(self):
        result = apply(self.report, self.answers, self.ids, self.labels)
        self.assertEqual(result["counts"]["old"]["control"], {"supported": 5})
        self.assertEqual(
            result["counts"]["new"]["control"], {"supported": 1, "pending": 4}
        )

    def test_missing_or_invalid_answers_cannot_pass(self):
        with self.assertRaises(ValueError):
            apply(self.report, self.answers, self.ids, {"a": "supported"})
        with self.assertRaises(ValueError):
            apply(self.report, self.answers, self.ids[:-1], self.labels)
        self.report["trials"][0]["choice"] = "invalid"
        with self.assertRaises(ValueError):
            apply(self.report, self.answers, self.ids, self.labels)

    def test_only_inspection_panel_can_report_an_identified_case(self):
        review = {"a": "identified", "b": "supported"}
        with self.assertRaises(ValueError):
            apply(self.report, self.answers, self.ids, review)
        self.report["replay"] = "source"
        for trial in self.report["trials"]:
            trial["case"] = "recorded"
            trial["arm"] = {"old": "prior", "new": "read"}[trial["arm"]]
        result = apply(self.report, self.answers, self.ids, review)
        self.assertEqual(result["counts"]["read"]["recorded"]["identified"], 1)
