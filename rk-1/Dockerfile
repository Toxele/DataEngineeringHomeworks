FROM lakehouse:hw6

WORKDIR /study
COPY requirements.txt .
RUN pip install --no-cache-dir --target /opt/rk1 -r requirements.txt
ENV PYTHONPATH=/opt/rk1 SPARK_HOME=/opt/rk1/pyspark PATH=/opt/rk1/bin:$PATH
COPY session.py ui_proxy.py .
ENTRYPOINT ["python", "session.py"]
