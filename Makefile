SHELL := /bin/bash

# ==============================================================================
# Configuration & Variables
# ==============================================================================
ROOT_DIR     := $(shell pwd)
BIN_DIR      := $(ROOT_DIR)/.bin
RUN_DIR      := $(ROOT_DIR)/.run
LOG_DIR      := $(ROOT_DIR)/.logs

# PostgreSQL Defaults
PGHOST       ?= localhost
PGPORT       ?= 5432
PGUSER       ?= postgres
PGDATABASE   ?= postgres

# AWS / SQS Defaults
AWS_REGION   ?= us-east-1
SQS_ENDPOINT ?=
SQS_ENDPOINT_FLAG := $(if $(SQS_ENDPOINT),--endpoint-url $(SQS_ENDPOINT),)

# Microservice List
SERVICES := orchestrator booking payment cdc-orchestrator cdc-booking cdc-payment sweeper

# Colors for terminal output
CYAN  := \033[36m
GREEN := \033[32m
YELLOW:= \033[33m
RED   := \033[31m
RESET := \033[0m

.DEFAULT_GOAL := help

# ==============================================================================
# Help
# ==============================================================================
.PHONY: help
help:
	@echo ""
	@echo -e "$(CYAN)======================================================================$(RESET)"
	@echo -e "$(CYAN)              ENDEAVOUR SAGA MICROSERVICES MAKEFILE                   $(RESET)"
	@echo -e "$(CYAN)======================================================================$(RESET)"
	@echo ""
	@echo -e "$(GREEN)Cluster Lifecycle (Background Daemons):$(RESET)"
	@echo "  make start                Build & start all microservices in background"
	@echo "  make stop                 Stop all running background microservices"
	@echo "  make restart              Stop and restart all microservices"
	@echo "  make status               Display status of all microservices"
	@echo "  make logs                 Follow logs for all microservices (or SVC=<name>)"
	@echo ""
	@echo -e "$(GREEN)Build & Clean:$(RESET)"
	@echo "  make build                Compile all 5 service binaries into $(BIN_DIR)"
	@echo "  make clean                Remove compiled binaries, logs, and PID files"
	@echo ""
	@echo -e "$(GREEN)Infrastructure & Setup:$(RESET)"
	@echo "  make init-env             Copy example.env files to .env where missing"
	@echo "  make init-db              Apply all 3 SQL schemas to PostgreSQL"
	@echo "  make init-sqs             Create 4 AWS SQS FIFO queues with dedup enabled"
	@echo "  make setup                Run init-env, init-db, and init-sqs"
	@echo ""
	@echo -e "$(GREEN)Interactive Service Runners (Foreground / Separate Terminals):$(RESET)"
	@echo "  make run-orchestrator     Run Orchestrator in foreground (Port 8080)"
	@echo "  make run-booking          Run Booking Worker in foreground"
	@echo "  make run-payment          Run Payment Worker in foreground"
	@echo "  make run-cdc-orchestrator Run CDC Relay for Orchestrator Outbox"
	@echo "  make run-cdc-booking      Run CDC Relay for Booking Outbox"
	@echo "  make run-cdc-payment      Run CDC Relay for Payment Outbox"
	@echo "  make run-sweeper          Run Distributed Timeout Sweeper Daemon"
	@echo ""
	@echo -e "$(GREEN)Testing & Verification:$(RESET)"
	@echo "  make test-booking         Run end-to-end booking verification via curl"
	@echo "  make test-unit            Run go test ./... across all packages"
	@echo ""

# ==============================================================================
# Directory Initialization
# ==============================================================================
.PHONY: init-dirs
init-dirs:
	@mkdir -p $(BIN_DIR) $(RUN_DIR) $(LOG_DIR)

# ==============================================================================
# Environment & Setup
# ==============================================================================
.PHONY: init-env
init-env:
	@echo -e "$(CYAN)[*] Setting up environment files...$(RESET)"
	@test -f orchestrator/.env || cp orchestrator/example.env orchestrator/.env
	@test -f booking/.env || cp booking/example.env booking/.env
	@test -f payment/.env || cp payment/example.env payment/.env
	@test -f sweeper_service/.env || cp sweeper_service/example.env sweeper_service/.env
	@test -f cdc_service/cdc_orchestrator.env || cp cdc_service/example.orchestrator.env cdc_service/cdc_orchestrator.env
	@test -f cdc_service/cdc_booking.env || cp cdc_service/example.booking.env cdc_service/cdc_booking.env
	@test -f cdc_service/cdc_payment.env || cp cdc_service/example.payment.env cdc_service/cdc_payment.env
	@echo -e "$(GREEN)[✓] Environment files ready.$(RESET)"

.PHONY: init-db
init-db:
	@echo -e "$(CYAN)[*] Applying SQL schemas to PostgreSQL ($(PGUSER)@$(PGHOST):$(PGPORT)/$(PGDATABASE))...$(RESET)"
	@psql -h $(PGHOST) -p $(PGPORT) -U $(PGUSER) -d $(PGDATABASE) -f orchestrator/db/init.sql
	@psql -h $(PGHOST) -p $(PGPORT) -U $(PGUSER) -d $(PGDATABASE) -f booking/db/init.sql
	@psql -h $(PGHOST) -p $(PGPORT) -U $(PGUSER) -d $(PGDATABASE) -f payment/db/init.sql
	@echo -e "$(GREEN)[✓] SQL schemas applied successfully.$(RESET)"

.PHONY: init-sqs
init-sqs:
	@echo -e "$(CYAN)[*] Creating SQS FIFO queues (Region: $(AWS_REGION))...$(RESET)"
	@aws sqs create-queue $(SQS_ENDPOINT_FLAG) --region $(AWS_REGION) --queue-name booking_ingress.fifo --attributes FifoQueue=true,ContentBasedDeduplication=true || true
	@aws sqs create-queue $(SQS_ENDPOINT_FLAG) --region $(AWS_REGION) --queue-name booking_egress.fifo --attributes FifoQueue=true,ContentBasedDeduplication=true || true
	@aws sqs create-queue $(SQS_ENDPOINT_FLAG) --region $(AWS_REGION) --queue-name payment_ingress.fifo --attributes FifoQueue=true,ContentBasedDeduplication=true || true
	@aws sqs create-queue $(SQS_ENDPOINT_FLAG) --region $(AWS_REGION) --queue-name payment_egress.fifo --attributes FifoQueue=true,ContentBasedDeduplication=true || true
	@echo -e "$(GREEN)[✓] SQS FIFO queues created.$(RESET)"

.PHONY: setup
setup: init-env init-db init-sqs

# ==============================================================================
# Compilation & Build
# ==============================================================================
.PHONY: build
build: init-dirs
	@echo -e "$(CYAN)[*] Compiling microservice binaries into $(BIN_DIR)...$(RESET)"
	@go build -o $(BIN_DIR)/orchestrator ./orchestrator
	@go build -o $(BIN_DIR)/booking ./booking
	@go build -o $(BIN_DIR)/payment ./payment
	@go build -o $(BIN_DIR)/cdc_service ./cdc_service
	@go build -o $(BIN_DIR)/sweeper_service ./sweeper_service
	@echo -e "$(GREEN)[✓] All binaries built successfully:$(RESET)"
	@ls -lh $(BIN_DIR)

.PHONY: clean
clean: stop
	@echo -e "$(YELLOW)[*] Cleaning binaries, logs, and runtime state...$(RESET)"
	@rm -rf $(BIN_DIR) $(RUN_DIR) $(LOG_DIR)
	@echo -e "$(GREEN)[✓] Clean complete.$(RESET)"

# ==============================================================================
# Individual Foreground Runners (For Separate Terminals)
# ==============================================================================
.PHONY: run-orchestrator
run-orchestrator:
	@echo -e "$(CYAN)[*] Starting Orchestrator service on port 8080...$(RESET)"
	cd orchestrator && go run main.go

.PHONY: run-booking
run-booking:
	@echo -e "$(CYAN)[*] Starting Booking worker service...$(RESET)"
	cd booking && go run main.go

.PHONY: run-payment
run-payment:
	@echo -e "$(CYAN)[*] Starting Payment worker service...$(RESET)"
	cd payment && go run main.go

.PHONY: run-cdc-orchestrator
run-cdc-orchestrator:
	@echo -e "$(CYAN)[*] Starting CDC relay for Orchestrator Outbox...$(RESET)"
	cd cdc_service && ENV_FILE=cdc_orchestrator.env go run .

.PHONY: run-cdc-booking
run-cdc-booking:
	@echo -e "$(CYAN)[*] Starting CDC relay for Booking Outbox...$(RESET)"
	cd cdc_service && ENV_FILE=cdc_booking.env go run .

.PHONY: run-cdc-payment
run-cdc-payment:
	@echo -e "$(CYAN)[*] Starting CDC relay for Payment Outbox...$(RESET)"
	cd cdc_service && ENV_FILE=cdc_payment.env go run .

.PHONY: run-sweeper
run-sweeper:
	@echo -e "$(CYAN)[*] Starting Distributed Timeout Sweeper daemon...$(RESET)"
	cd sweeper_service && go run .

# ==============================================================================
# Background Cluster Management
# ==============================================================================
define start_daemon
	@if [ -f "$(RUN_DIR)/$(1).pid" ] && kill -0 $$(cat "$(RUN_DIR)/$(1).pid") 2>/dev/null; then \
		echo -e "$(YELLOW)[!] $(1) is already running (PID: $$(cat $(RUN_DIR)/$(1).pid))$(RESET)"; \
	else \
		echo -e "$(CYAN)[+] Launching $(1)...$(RESET)"; \
		(cd $(2) && $(3) $(BIN_DIR)/$(4) > $(LOG_DIR)/$(1).log 2>&1 & echo $$! > $(RUN_DIR)/$(1).pid); \
		sleep 0.2; \
		if kill -0 $$(cat "$(RUN_DIR)/$(1).pid") 2>/dev/null; then \
			echo -e "$(GREEN)[✓] $(1) started (PID: $$(cat $(RUN_DIR)/$(1).pid))$(RESET)"; \
		else \
			echo -e "$(RED)[✗] $(1) failed to start! Check $(LOG_DIR)/$(1).log$(RESET)"; \
			rm -f "$(RUN_DIR)/$(1).pid"; \
		fi \
	fi
endef

define stop_daemon
	@if [ -f "$(RUN_DIR)/$(1).pid" ]; then \
		PID=$$(cat "$(RUN_DIR)/$(1).pid"); \
		if kill -0 $$PID 2>/dev/null; then \
			echo -e "$(YELLOW)[-] Stopping $(1) (PID: $$PID)...$(RESET)"; \
			kill -TERM $$PID 2>/dev/null || true; \
			for i in $$(seq 1 30); do \
				if ! kill -0 $$PID 2>/dev/null; then break; fi; \
				sleep 0.1; \
			done; \
			if kill -0 $$PID 2>/dev/null; then \
				echo -e "$(RED)[!] $(1) did not stop gracefully, sending SIGKILL...$(RESET)"; \
				kill -KILL $$PID 2>/dev/null || true; \
			fi \
		fi; \
		rm -f "$(RUN_DIR)/$(1).pid"; \
		echo -e "$(GREEN)[✓] $(1) stopped.$(RESET)"; \
	fi
endef

.PHONY: start
start: build init-dirs
	@echo ""
	@echo -e "$(CYAN)======================================================================$(RESET)"
	@echo -e "$(CYAN)             STARTING ALL ENDEAVOUR MICROSERVICES                    $(RESET)"
	@echo -e "$(CYAN)======================================================================$(RESET)"
	$(call start_daemon,orchestrator,orchestrator,,orchestrator)
	$(call start_daemon,booking,booking,,booking)
	$(call start_daemon,payment,payment,,payment)
	$(call start_daemon,cdc-orchestrator,cdc_service,ENV_FILE=cdc_orchestrator.env,cdc_service)
	$(call start_daemon,cdc-booking,cdc_service,ENV_FILE=cdc_booking.env,cdc_service)
	$(call start_daemon,cdc-payment,cdc_service,ENV_FILE=cdc_payment.env,cdc_service)
	$(call start_daemon,sweeper,sweeper_service,,sweeper_service)
	@echo ""
	@$(MAKE) --no-print-directory status

.PHONY: stop
stop:
	@echo ""
	@echo -e "$(YELLOW)======================================================================$(RESET)"
	@echo -e "$(YELLOW)             STOPPING ALL ENDEAVOUR MICROSERVICES                    $(RESET)"
	@echo -e "$(YELLOW)======================================================================$(RESET)"
	$(call stop_daemon,orchestrator)
	$(call stop_daemon,booking)
	$(call stop_daemon,payment)
	$(call stop_daemon,cdc-orchestrator)
	$(call stop_daemon,cdc-booking)
	$(call stop_daemon,cdc-payment)
	$(call stop_daemon,sweeper)
	@rm -f $(RUN_DIR)/*.pid
	@echo -e "$(GREEN)[✓] All microservices stopped.$(RESET)"

.PHONY: restart
restart: stop start

.PHONY: status
status:
	@echo ""
	@echo -e "$(CYAN)======================================================================$(RESET)"
	@echo -e "$(CYAN)                   MICROSERVICE STATUS OVERVIEW                       $(RESET)"
	@echo -e "$(CYAN)======================================================================$(RESET)"
	@printf "%-22s %-12s %-12s %s\n" "SERVICE" "STATUS" "PID" "LOG FILE"
	@printf "%-22s %-12s %-12s %s\n" "----------------------" "------------" "------------" "----------------------"
	@for svc in $(SERVICES); do \
		if [ -f "$(RUN_DIR)/$$svc.pid" ]; then \
			PID=$$(cat "$(RUN_DIR)/$$svc.pid"); \
			if kill -0 $$PID 2>/dev/null; then \
				printf "%-22s $(GREEN)%-12s$(RESET) %-12s %s\n" "$$svc" "RUNNING" "$$PID" "$(LOG_DIR)/$$svc.log"; \
			else \
				printf "%-22s $(RED)%-12s$(RESET) %-12s %s\n" "$$svc" "DEAD" "$$PID" "$(LOG_DIR)/$$svc.log"; \
			fi \
		else \
			printf "%-22s $(YELLOW)%-12s$(RESET) %-12s %s\n" "$$svc" "STOPPED" "-" "-"; \
		fi \
	done
	@echo ""

.PHONY: logs
logs:
	@if [ -n "$(SVC)" ]; then \
		if [ -f "$(LOG_DIR)/$(SVC).log" ]; then \
			echo -e "$(CYAN)[*] Tailing log for $(SVC)...$(RESET)"; \
			tail -f "$(LOG_DIR)/$(SVC).log"; \
		else \
			echo -e "$(RED)[!] Log file $(LOG_DIR)/$(SVC).log not found!$(RESET)"; \
		fi \
	else \
		echo -e "$(CYAN)[*] Tailing all logs in $(LOG_DIR)/... (Press Ctrl+C to stop)$(RESET)"; \
		tail -f $(LOG_DIR)/*.log; \
	fi

# ==============================================================================
# Testing & Verification
# ==============================================================================
.PHONY: test-unit
test-unit:
	@echo -e "$(CYAN)[*] Running all Go unit tests...$(RESET)"
	go test -v ./...

.PHONY: test-booking
test-booking:
	@echo ""
	@echo -e "$(CYAN)======================================================================$(RESET)"
	@echo -e "$(CYAN)           END-TO-END SAGA WORKFLOW TEST (TICKET BOOKING)             $(RESET)"
	@echo -e "$(CYAN)======================================================================$(RESET)"
	@echo -e "$(CYAN)[1/3] Generating UUIDv7 Workflow ID from Orchestrator...$(RESET)"
	@RESP=$$(curl -s -f http://localhost:8080/get/generate_workflow_id) || { echo -e "$(RED)[!] Orchestrator not responding on http://localhost:8080. Is it running?$(RESET)"; exit 1; }; \
	WF_ID=$$(echo "$$RESP" | grep -o '"workflow_id":"[^"]*' | cut -d'"' -f4); \
	if [ -z "$$WF_ID" ]; then echo -e "$(RED)[!] Failed to parse workflow ID from: $$RESP$(RESET)"; exit 1; fi; \
	echo -e "$(GREEN)[✓] Generated Workflow ID: $$WF_ID$(RESET)"; \
	echo ""; \
	echo -e "$(CYAN)[2/3] Submitting ticket booking request (2 seats)...$(RESET)"; \
	POST_RESP=$$(curl -s -w "\nHTTP_STATUS:%{http_code}" -X POST http://localhost:8080/post/create_workflow \
		-H "Content-Type: application/json" \
		-d "{\"workflow_id\":\"$$WF_ID\",\"num_seats\":2,\"full_name\":\"Test Passenger\",\"email\":\"passenger@example.com\",\"payment_method\":\"CREDIT_CARD\"}"); \
	STATUS_CODE=$$(echo "$$POST_RESP" | grep "HTTP_STATUS" | cut -d':' -f2); \
	BODY=$$(echo "$$POST_RESP" | grep -v "HTTP_STATUS"); \
	echo "Response ($$STATUS_CODE): $$BODY"; \
	if [ "$$STATUS_CODE" != "200" ] && [ "$$STATUS_CODE" != "202" ] && [ "$$STATUS_CODE" != "208" ]; then \
		echo -e "$(RED)[!] Unexpected HTTP status code: $$STATUS_CODE$(RESET)"; \
		exit 1; \
	fi; \
	echo ""; \
	echo -e "$(CYAN)[3/3] Polling /get/ticket/$$WF_ID for Saga completion...$(RESET)"; \
	for i in $$(seq 1 20); do \
		TICKET_RESP=$$(curl -s http://localhost:8080/get/ticket/$$WF_ID); \
		if echo "$$TICKET_RESP" | grep -q '"status":"CONFIRMED"'; then \
			echo ""; \
			echo -e "$(GREEN)======================================================================$(RESET)"; \
			echo -e "$(GREEN)[✓] SAGA COMPLETED SUCCESSFULLY! Confirmed Ticket Details:$(RESET)"; \
			echo -e "$(GREEN)======================================================================$(RESET)"; \
			echo "$$TICKET_RESP"; \
			exit 0; \
		fi; \
		echo "Attempt $$i/20: Waiting for workers and CDC... ($$TICKET_RESP)"; \
		sleep 2; \
	done; \
	echo -e "$(RED)[!] Timeout waiting for ticket to confirm. Check $(LOG_DIR)/*.log for worker/CDC details.$(RESET)"; \
	exit 1
