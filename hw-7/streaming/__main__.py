import argparse

from .backend import BackendServer
from .observability import Metrics, Topics, Verification
from .services import AnswerSink, DecisionService, VacancyProducer
from .storage import BatchPreparation


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "service",
        choices=[
            "backend",
            "prepare",
            "producer",
            "decision",
            "sink",
            "monitor",
            "verify",
            "topics",
        ],
    )
    arguments = parser.parse_args()
    services = {
        "backend": lambda: BackendServer().serve_forever(),
        "prepare": lambda: BatchPreparation().run(),
        "producer": lambda: VacancyProducer().run(),
        "decision": lambda: DecisionService().run(),
        "sink": lambda: AnswerSink().run(),
        "topics": lambda: Topics().run(),
        "monitor": lambda: Metrics().run(),
        "verify": lambda: Verification().run(),
    }
    services[arguments.service]()


if __name__ == "__main__":
    main()
