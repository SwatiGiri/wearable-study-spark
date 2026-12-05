SPARK_SUBMIT ?= spark-submit
PYTHON ?= python
MASTER ?= local[4]
SHUFFLE_PARTITIONS ?= 16
DRIVER_MEMORY ?= 2g
INPUT ?= .local/input
OUTPUT ?= .local/snapshot
PARTICIPANTS ?= 400
export SPARK_LOCAL_IP ?= 127.0.0.1

SUBMIT = $(SPARK_SUBMIT) --master "$(MASTER)" --driver-memory "$(DRIVER_MEMORY)" \
	--conf spark.sql.shuffle.partitions=$(SHUFFLE_PARTITIONS)

.PHONY: demo generate run test
demo: generate
	$(MAKE) run

generate:
	$(SUBMIT) generate.py --output "$(INPUT)" --participants "$(PARTICIPANTS)"

run:
	$(SUBMIT) pipeline.py --input "$(INPUT)" --output "$(OUTPUT)"

test:
	PYSPARK_SUBMIT_ARGS='--master local[2] --conf spark.sql.shuffle.partitions=4 pyspark-shell' \
		$(PYTHON) -m unittest discover -s tests -v
