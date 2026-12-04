# Standalone Thrift skipping benchmark. Needs g++, thrift-compiler and libthrift-dev (same version).
#   make data   write bench/data/*.bin from the repo's footer builders (uses ../.venv)
#   make run    build and run the benchmark pinned to one core
#   make fuzz   ASan/UBSan build, then mutation fuzz on the small footers
#   make clean  remove generated code and binaries (keeps data/)
CXX ?= g++
CPU ?= 2
GEN := gen
FLAGS := -std=c++17 -march=native -I$(GEN)
RELEASE := -O3 -DNDEBUG
LIBSRC := $(GEN)/footer_core_current_types.cpp $(GEN)/footer_core_soa_types.cpp $(GEN)/parquet_types.cpp

skip_bench: skip_bench.cpp $(GEN)/stamp
	$(CXX) $(FLAGS) $(RELEASE) -o $@ skip_bench.cpp $(LIBSRC) -lthrift

skip_bench_asan: skip_bench.cpp $(GEN)/stamp
	$(CXX) $(FLAGS) -O1 -g -fsanitize=address,undefined -fno-sanitize-recover=all -o $@ skip_bench.cpp $(LIBSRC) -lthrift

# Same codegen as setup.py: underscore copies, and parquet.thrift cut before `struct SchemaLayout {`.
$(GEN)/stamp: ../footer-core-current.thrift ../footer-core-soa.thrift ../parquet.thrift
	mkdir -p $(GEN)
	cp ../footer-core-current.thrift $(GEN)/footer_core_current.thrift
	cp ../footer-core-soa.thrift $(GEN)/footer_core_soa.thrift
	sed '/^struct SchemaLayout {/,$$d' ../parquet.thrift > $(GEN)/parquet.thrift
	thrift -r --gen cpp -out $(GEN) $(GEN)/footer_core_current.thrift
	thrift -r --gen cpp -out $(GEN) $(GEN)/footer_core_soa.thrift
	touch $@

data:
	../.venv/bin/python dump_footers.py

run: skip_bench
	taskset -c $(CPU) ./skip_bench data/current_*.bin data/soa_*.bin data/real_*.bin

fuzz: skip_bench_asan
	./skip_bench_asan --fuzz 3000 data/*_c16_rg100.bin

clean:
	rm -rf $(GEN) skip_bench skip_bench_asan

.PHONY: data run fuzz clean
