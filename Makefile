CXX ?= g++
CXXFLAGS ?= -std=c++20 -O3 -Wall -Wextra -Wshadow -Iinclude
BIN_DIR = bin
SRC_DIR = src
TARGET = $(BIN_DIR)/solver

.PHONY: all clean test suite benchmark

all: $(TARGET)

$(TARGET): $(SRC_DIR)/solver.cpp | $(BIN_DIR)
	$(CXX) $(CXXFLAGS) $< -o $@

$(BIN_DIR):
	mkdir -p $(BIN_DIR)

test: $(TARGET)
	@echo "Running single verification case..."
	@python3 simulator/simulator.py suites/default/cloud_bound_0.json $(TARGET) --verbose

suite: $(TARGET)
	@echo "Running benchmark across default test suite..."
	@python3 simulator/compare.py suites/default $(TARGET)

clean:
	rm -rf $(BIN_DIR) *.dSYM
