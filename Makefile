BINARY := db-redis

.PHONY: all build test lint demo build-pages clean

all: lint test build

build:
	mvn -B -DskipTests package

test:
	mvn -B test

lint:
	mvn -B test-compile -Dmaven.compiler.showWarnings=true -Dmaven.compiler.failOnWarning=true

demo: build
	java -jar target/$(BINARY).jar --demo

build-pages:
	@rm -rf dist && mkdir -p dist
	cp -R web/* dist/
	mvn -B -Ppages process-classes
	touch dist/.nojekyll

clean:
	mvn -B clean
	rm -rf dist/
