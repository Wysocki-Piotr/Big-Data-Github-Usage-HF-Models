# Official Spark image plus the Python packages used by the jobs and notebooks
ARG SPARK_IMAGE
FROM ${SPARK_IMAGE}
USER root
RUN pip install --no-cache-dir "jupyterlab>=4,<5" "pandas<3" "numpy<2" pyyaml happybase==1.3.0 pytest
