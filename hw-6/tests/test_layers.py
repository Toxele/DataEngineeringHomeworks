import unittest

from pyspark.sql import SparkSession

from lakehouse.gold import GoldLayer
from lakehouse.silver import SilverLayer


class LayerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("hw6-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def row(self, identifier, **values):
        source = {
            "vacancy_id": str(identifier),
            "name": "Разработчик 1C",
            "role": "Программист, разработчик",
            "area": "Москва",
            "currency": "RUR",
            "gross": "false",
            "salary_from": "100000",
            "salary_to": "200000",
            "published_at": "2024-09-02",
            "snapshot_date": "2024-09-03",
            "key_skills": "SQL;Python",
        }

        return source | values

    def test_net_salary_and_unicode_skills(self):
        source = self.spark.createDataFrame(
            [
                self.row(1, gross="true", key_skills="\t SQL\u00a0 ; sql ; 1c ;Python"),
                self.row(2),
                self.row(3, name="Разработчик Java"),
            ]
        )
        values = {row.vacancy_id: row for row in SilverLayer().prepare(source).collect()}
        self.assertEqual(set(values), {1, 2})
        self.assertEqual(values[1].skills, ["1с", "python", "sql"])
        self.assertEqual(values[1].salary_net, 130500)
        self.assertIsNone(values[1].salary_hw3)
        self.assertEqual(values[2].salary_hw3, 150000)

    def test_quality_keeps_frequency_and_excludes_invalid_salary(self):
        layer = SilverLayer()
        source = self.spark.createDataFrame(
            [
                self.row(1, salary_from="200000", salary_to="100000"),
                self.row(2, salary_from="500", salary_to="1000"),
                self.row(3, published_at="2099-01-01"),
            ]
        )
        clean, metrics = layer.checks(layer.prepare(source))
        self.assertEqual(metrics["salary_bounds"], 1)
        self.assertEqual(metrics["salary_range"], 1)
        self.assertEqual(metrics["publication_date"], 1)
        self.assertEqual(clean.count(), 2)
        self.assertTrue(all(row.salary_net is None for row in clean.collect()))

    def test_exact_median_threshold_and_combinations(self):
        rows = [
            (index, ["a", "b", "c"], float(index * 1000), float(index * 1000))
            for index in range(1, 11)
        ]
        rows += [(11, ["a", "b", "c"], None, None)]
        silver = self.spark.createDataFrame(
            rows, "vacancy_id long, skills array<string>, salary_net double, salary_hw3 double"
        )
        gold = GoldLayer()
        current = gold.calculate(silver, 10).collect()
        self.assertEqual(len(current), 7)
        self.assertTrue(all(row.vacancies == 11 and row.salary_n == 10 for row in current))
        self.assertTrue(all(row.median_salary == 5500 for row in current))
        self.assertTrue(
            all(row.median_salary is None for row in gold.calculate(silver, 30).collect())
        )


if __name__ == "__main__":
    unittest.main()
