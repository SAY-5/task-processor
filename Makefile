JAVA_HOME ?= $(shell /usr/libexec/java_home -v 21 2>/dev/null || echo "")
MVN := JAVA_HOME=$(JAVA_HOME) mvn -B -ntp

.PHONY: help build test it package image up down clean fmt

help:
	@echo "Targets: build test it package image up down clean fmt"

build:
	$(MVN) -DskipTests compile

test:
	$(MVN) test

it:
	$(MVN) verify -Dskip.unit=false

package:
	$(MVN) -DskipTests package

image:
	docker build -t task-processor:dev .

up:
	docker compose up --build

down:
	docker compose down -v

clean:
	$(MVN) clean

fmt:
	$(MVN) spotless:apply
