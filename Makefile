CXX = g++
CXXFLAGS = -std=c++17 -O2 -Wall -Wextra -pthread

all: build/server build/archive build/client build/load

build:
	mkdir -p build

build/server: server/server.cpp common/protocol.h common/journal.h | build
	$(CXX) $(CXXFLAGS) $< -o $@

build/archive: archive/archive.cpp common/protocol.h common/journal.h | build
	$(CXX) $(CXXFLAGS) $< -o $@

build/client: client/client.cpp common/protocol.h common/journal.h | build
	$(CXX) $(CXXFLAGS) $< -o $@

build/load: client/load.cpp common/protocol.h common/journal.h server/metrics.h | build
	$(CXX) $(CXXFLAGS) $< -o $@

clean:
	rm -rf build data

.PHONY: all clean
