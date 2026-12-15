import unittest

from streaming.common import Messages
from streaming.rules import DecisionRules


class DecisionTests(unittest.TestCase):
    def setUp(self):
        self.rules = DecisionRules()

    def test_title_has_priority_over_team_description(self):
        result = self.rules.predict("Junior разработчик 1С", "В команде работают senior и teamlead")
        self.assertEqual(result["grade"], "junior")

    def test_russian_inflections_and_synonyms(self):
        self.assertEqual(
            self.rules.predict("Для начинающих разработчиков 1С", "")["grade"], "junior"
        )
        self.assertEqual(self.rules.predict("Руководителя команды 1С", "")["grade"], "lead")
        self.assertEqual(
            self.rules.predict("Разработчик 1С", "Работа в гибридном формате")["work_format"],
            "гибрид",
        )
        self.assertEqual(
            self.rules.predict("Разработчик 1С", "Возможность удалённой работы")["work_format"],
            "удалённо",
        )

    def test_html_and_unknown_values(self):
        result = self.rules.predict("Разработчик 1С", "<p>SQL</p><p>XML</p>")
        self.assertEqual(result["grade"], "unknown")
        self.assertEqual(result["work_format"], "не указано")

    def test_grade_words_do_not_match_substrings(self):
        self.assertEqual(
            self.rules.predict("Разработчик 1С", "leadership seniority")["grade"], "unknown"
        )

    def test_company_description_does_not_assign_a_grade(self):
        result = self.rules.predict(
            "Разработчик 1С", "Мы ведущая компания. Работа с руководителем проекта."
        )
        self.assertEqual(result["grade"], "unknown")

    def test_answer_contract_rejects_invalid_values(self):
        row = {
            "vacancy_id": 1,
            "grade": "middle",
            "work_format": "офис",
            "model": "rules-snowball-v1",
            "answered_at": "2026-12-15T12:00:00+00:00",
        }
        Messages.validate_answer(row)

        with self.assertRaises(ValueError):
            Messages.validate_answer(row | {"grade": "expert"})

        with self.assertRaises(ValueError):
            Messages.validate_answer(row | {"extra": 1})


if __name__ == "__main__":
    unittest.main()
