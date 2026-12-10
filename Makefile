CXX = g++
CXXFLAGS = -std=c++17 -O2 -Wall -Wextra -pthread

all: server client archive

server: src/server.cpp src/proto.hpp
	$(CXX) $(CXXFLAGS) src/server.cpp -o server

client: src/client.cpp src/proto.hpp
	$(CXX) $(CXXFLAGS) src/client.cpp -o client

archive: src/archive.cpp src/proto.hpp
	$(CXX) $(CXXFLAGS) src/archive.cpp -o archive

clean:
	rm -f server client archive

.PHONY: all clean
