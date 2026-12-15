import re
from html.parser import HTMLParser

import snowballstemmer


class PlainText(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []

    def handle_data(self, data):
        self.parts.append(data)

    @classmethod
    def parse(cls, text):
        parser = cls()
        parser.feed(text)

        return " ".join(parser.parts)


class DecisionRules:
    MODEL = "rules-snowball-v1"
    GRADE_WORDS = {
        "lead": ("lead", "teamlead", "тимлид", "руководитель", "лидер"),
        "senior": ("senior", "sr", "сеньор", "сениор", "старший", "ведущий"),
        "middle": ("middle", "mid", "мидл", "миддл"),
        "junior": ("junior", "jr", "джун", "джуниор", "стажер", "начинающий", "младший"),
    }
    FORMAT_WORDS = {
        "гибрид": ("hybrid", "гибрид", "гибридный"),
        "удалённо": (
            "remote",
            "удаленно",
            "удаленный",
            "удаленка",
            "дистанционно",
            "дистанционный",
            "дистанционка",
        ),
        "офис": ("office", "onsite", "офис", "офисный"),
    }

    def __init__(self):
        self.stemmer = snowballstemmer.stemmer("russian")
        self.grades = {
            label: self.tokens(" ".join(words)) for label, words in self.GRADE_WORDS.items()
        }
        self.formats = {
            label: self.tokens(" ".join(words)) for label, words in self.FORMAT_WORDS.items()
        }
        generic_roles = self.tokens("руководитель лидер старший ведущий младший")
        self.body_grades = {label: words - generic_roles for label, words in self.grades.items()}

    def tokens(self, text):
        words = re.findall("[a-zа-я]+", PlainText.parse(text).lower().replace("ё", "е"))

        return set(self.stemmer.stemWords(words))

    @staticmethod
    def choose(tokens, rules, default):
        return next((label for label, words in rules.items() if tokens & words), default)

    def predict(self, name, description):
        title = self.tokens(name)
        body = self.tokens(description)
        grade = self.choose(title, self.grades, "unknown")
        work_format = self.choose(title, self.formats, "не указано")

        if grade == "unknown":
            grade = self.choose(body, self.body_grades, "unknown")

        if work_format == "не указано":
            work_format = self.choose(body, self.formats, "не указано")

        return {"grade": grade, "work_format": work_format, "model": self.MODEL}
