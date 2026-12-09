from pyspark.sql import functions as F


class SilverLayer:
    def prepare(self, bronze):
        title = F.lower(F.col("name"))
        words = F.split(F.regexp_replace(title, "1c", "1с"), "[^a-zа-яё0-9]+")
        selected = bronze.filter(
            (F.col("role") == "Программист, разработчик")
            & F.array_contains(words, "1с")
            & (
                title.contains("программист")
                | title.contains("разработчик")
                | title.contains("developer")
            )
        )
        skills = F.array_sort(
            F.array_distinct(
                F.filter(
                    F.transform(
                        F.split(F.coalesce(F.col("key_skills"), F.lit("")), ";"),
                        lambda item: F.regexp_replace(
                            F.trim(F.regexp_replace(F.lower(item), r"(?U)\s+", " ")), "1c", "1с"
                        ),
                    ),
                    lambda item: item != "",
                )
            )
        )
        typed = selected.select(
            F.col("vacancy_id").cast("long").alias("vacancy_id"),
            "name",
            "area",
            "currency",
            F.to_date("published_at").alias("published_at"),
            F.to_date("snapshot_date").alias("snapshot_date"),
            F.col("salary_from").cast("double").alias("salary_from"),
            F.col("salary_to").cast("double").alias("salary_to"),
            F.when(F.lower("gross") == "true", True)
            .when(F.lower("gross") == "false", False)
            .alias("gross"),
            skills.alias("skills"),
        )
        midpoint = F.when(
            F.col("salary_from").isNotNull() & F.col("salary_to").isNotNull(),
            (F.col("salary_from") + F.col("salary_to")) / 2,
        ).otherwise(F.coalesce("salary_from", "salary_to"))
        bounds = (
            (F.col("salary_from").isNull() | (F.col("salary_from") > 0))
            & (F.col("salary_to").isNull() | (F.col("salary_to") > 0))
            & (
                F.col("salary_from").isNull()
                | F.col("salary_to").isNull()
                | (F.col("salary_from") <= F.col("salary_to"))
            )
        )
        native_salary = F.when(
            F.col("gross").isNotNull() & bounds,
            midpoint * F.when(F.col("gross"), 0.87).otherwise(1.0),
        )
        salary = F.when(F.col("currency") == "RUR", native_salary)

        return (
            typed.withColumn("salary_net_native", native_salary)
            .withColumn("salary_net", salary)
            .withColumn("salary_hw3", F.when(~F.col("gross"), salary))
        )

    def checks(self, frame):
        # Обязательные поля позволяют связать запись с вакансией и датой публикации.
        required = (
            F.col("vacancy_id").isNotNull()
            & F.col("published_at").isNotNull()
            & (F.length(F.trim("name")) > 0)
        )
        # Будущая дата публикации указывает на ошибку исходных данных.
        date_valid = F.col("published_at") <= F.current_date()
        # Одинаковый ID несколько раз увеличивает частоты и вес зарплаты в медиане.
        duplicate_ids = frame.groupBy("vacancy_id").count().filter("count > 1").count()
        # Навыки должны быть непустыми уникальными строками после нормализации.
        skills_valid = (F.size("skills") == F.size(F.array_distinct("skills"))) & F.forall(
            "skills", lambda item: F.length(item) > 0
        )
        # Неположительные и перепутанные границы делают зарплатный диапазон некорректным.
        bounds_valid = (
            (F.col("salary_from").isNull() | (F.col("salary_from") > 0))
            & (F.col("salary_to").isNull() | (F.col("salary_to") > 0))
            & (
                F.col("salary_from").isNull()
                | F.col("salary_to").isNull()
                | (F.col("salary_from") <= F.col("salary_to"))
            )
        )
        # Нетипичная зарплата сохраняется как пропуск и не искажает медиану.
        salary_valid = F.col("salary_net").isNull() | F.col("salary_net").between(10000, 2000000)
        rules = {
            "required_fields": required,
            "publication_date": date_valid,
            "skills": skills_valid,
            "salary_bounds": bounds_valid,
            "salary_range": salary_valid,
        }
        metrics = (
            frame.agg(
                *[
                    F.sum(F.when(~F.coalesce(rule, F.lit(False)), 1).otherwise(0)).alias(name)
                    for name, rule in rules.items()
                ]
            )
            .first()
            .asDict()
        )
        metrics["duplicate_ids"] = duplicate_ids

        if duplicate_ids:
            raise ValueError("Duplicate vacancy identifiers")

        clean = frame.filter(required & date_valid & skills_valid).withColumn(
            "salary_net", F.when(salary_valid & bounds_valid, F.col("salary_net"))
        )

        return clean, metrics
