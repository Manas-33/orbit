PROTO_FILE=api/proto/orbit.proto
DEMO_COMPOSE=demo/docker-compose.yml

.PHONY: proto test-go test-py demo demo-up demo-run demo-down demo-record

proto:
	./scripts/generate_proto.sh

test-go:
	go test ./...

test-py:
	PYTHONPATH=worker python3 -m pytest worker/tests

# Bring up the 2-worker demo stack and run the kill-a-worker chaos scenario.
demo: demo-up demo-run

demo-up:
	docker compose -f $(DEMO_COMPOSE) up --build -d

demo-run:
	./demo/chaos.sh

demo-down:
	docker compose -f $(DEMO_COMPOSE) down -v

# Record the chaos scenario to a GIF. Requires: brew install asciinema agg
# Run `make demo-up` first so the recording captures only the scenario, not the build.
demo-record:
	asciinema rec --overwrite --window-size 100x30 --command ./demo/chaos.sh demo/orbit-demo.cast
	agg --theme monokai --idle-time-limit 2 demo/orbit-demo.cast demo/orbit-demo.gif
	@echo "wrote demo/orbit-demo.gif"
