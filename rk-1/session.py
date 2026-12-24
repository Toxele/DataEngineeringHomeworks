import signal
from pathlib import Path
from threading import Event, Thread

import nbformat
from jupyter_client import KernelManager
from nbclient import NotebookClient
from ui_proxy import StudyUI


class StudySession:
    def __init__(self):
        self.path = Path("/study/analysis.ipynb")
        self.finished = Event()
        self.kernel = KernelManager(kernel_name="python3")
        self.ui = None

    def stop(self, *_):
        self.finished.set()

    def run(self):
        signal.signal(signal.SIGTERM, self.stop)
        signal.signal(signal.SIGINT, self.stop)
        notebook = nbformat.read(self.path, as_version=4)
        self.kernel.start_kernel(cwd="/study")

        try:
            client = NotebookClient(
                notebook,
                km=self.kernel,
                timeout=600,
                record_timing=False,
            )
            client.execute()
            nbformat.write(notebook, self.path)
            self.ui = StudyUI()
            Thread(target=self.ui.serve_forever, daemon=True).start()
            Path("/study/artifacts/ready").write_text("ready", encoding="utf-8")
            print("Notebook completed. Spark UI: http://127.0.0.1:4048", flush=True)
            self.finished.wait()
        finally:
            if self.ui is not None:
                self.ui.shutdown()
                self.ui.server_close()

            self.kernel.shutdown_kernel(now=True)


if __name__ == "__main__":
    StudySession().run()
