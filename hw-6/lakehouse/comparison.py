import csv
import json
import statistics
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path


class HomeworkComparison:
    def __init__(self):
        self.counts = Counter()
        self.salaries = defaultdict(list)

        with Path("/reference/vacancies.csv").open(encoding="utf-8", newline="") as stream:
            for row in csv.DictReader(stream):
                skills = json.loads(row["skills"])

                for size in (1, 2, 3):
                    for stack in combinations(skills, size):
                        self.counts[stack] += 1

                        if row["salary"]:
                            self.salaries[stack].append(float(row["salary"]))

    def compare(self, rows):
        actual = {tuple(row["skills"]): row for row in rows}
        assert actual.keys() == self.counts.keys(), "Stack keys differ from homework 3"

        for stack, count in self.counts.items():
            row = actual[stack]
            assert row["vacancies"] == count, stack
            assert row["hw3_salary_n"] == len(self.salaries[stack]), stack
            median = (
                statistics.median(self.salaries[stack]) if len(self.salaries[stack]) >= 30 else None
            )
            assert row["hw3_median_salary"] == median, stack

        result = []

        for size in (1, 2, 3):
            selected = sorted(
                (stack for stack in actual if len(stack) == size),
                key=lambda stack: (-self.counts[stack], stack),
            )[:10]

            for position, stack in enumerate(selected, 1):
                row = actual[stack]
                result.append(
                    {
                        "stack_size": size,
                        "rank": position,
                        "skills": " + ".join(stack),
                        "hw3_frequency": self.counts[stack],
                        "gold_frequency": row["vacancies"],
                        "hw3_salary_n": len(self.salaries[stack]),
                        "gold_salary_n": row["salary_n"],
                        "hw3_median": row["hw3_median_salary"],
                        "gold_median": row["median_salary"],
                    }
                )

        return result
