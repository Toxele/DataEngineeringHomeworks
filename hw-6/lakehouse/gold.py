from pyspark.sql import functions as F


class GoldLayer:
    @staticmethod
    def stacks(silver):
        first = silver.select(
            "vacancy_id",
            "skills",
            "salary_net",
            "salary_hw3",
            F.posexplode("skills").alias("i", "a"),
        )
        one = first.select("vacancy_id", "salary_net", "salary_hw3", F.array("a").alias("skills"))
        pairs = first.select(
            "vacancy_id",
            "skills",
            "salary_net",
            "salary_hw3",
            "i",
            "a",
            F.posexplode("skills").alias("j", "b"),
        ).filter("j > i")
        two = pairs.select(
            "vacancy_id", "salary_net", "salary_hw3", F.array("a", "b").alias("skills")
        )
        triples = pairs.select(
            "vacancy_id",
            "salary_net",
            "salary_hw3",
            "i",
            "j",
            "a",
            "b",
            F.posexplode("skills").alias("k", "c"),
        ).filter("k > j")
        three = triples.select(
            "vacancy_id", "salary_net", "salary_hw3", F.array("a", "b", "c").alias("skills")
        )

        return one.unionByName(two).unionByName(three)

    def calculate(self, silver, threshold):
        return (
            self.stacks(silver)
            .groupBy("skills")
            .agg(
                F.count("*").alias("vacancies"),
                F.count("salary_net").alias("salary_n"),
                F.when(F.count("salary_net") >= threshold, F.median("salary_net")).alias(
                    "median_salary"
                ),
                F.count("salary_hw3").alias("hw3_salary_n"),
                F.when(F.count("salary_hw3") >= 30, F.median("salary_hw3")).alias(
                    "hw3_median_salary"
                ),
            )
            .withColumn("stack_size", F.size("skills"))
            .withColumn("threshold", F.lit(threshold))
        )
