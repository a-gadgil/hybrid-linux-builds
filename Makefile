.PHONY: all api worker clean

all: api worker

api:
	mkdir -p bin
	cd services/api && go build -o ../../bin/lab-api .

worker:
	cmake -S services/worker -B services/worker/build -DCMAKE_BUILD_TYPE=Release
	cmake --build services/worker/build -j$$(nproc)
	mkdir -p bin && cp services/worker/build/lab-worker bin/lab-worker

clean:
	rm -rf bin services/worker/build
