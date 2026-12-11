# TickToTrade build (DD-05: CMakeLists.txt is the primary build for CI; this Makefile is the
# zero-dependency fallback and works without cmake).
#   make                 # release build of everything
#   make test            # build + run all unit/component tests
#   make BUILD=sanitize test    # ASan + UBSan
#   make BUILD=tsan test        # ThreadSanitizer
#   make WERROR=1        # warnings as errors (CI)
BUILD  ?= release
CXX    ?= g++
OUT    := build/$(BUILD)

BASE_FLAGS := -std=c++20 -I. -Wall -Wextra -Wpedantic -Wshadow -pthread -MMD -MP
ifeq ($(WERROR),1)
BASE_FLAGS += -Werror
endif

ifeq ($(BUILD),release)
MODE_FLAGS := -O2 -march=native -DNDEBUG -g
else ifeq ($(BUILD),debug)
MODE_FLAGS := -O0 -g
else ifeq ($(BUILD),sanitize)
MODE_FLAGS := -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer -DTTT_SANITIZE
else ifeq ($(BUILD),tsan)
MODE_FLAGS := -O1 -g -fsanitize=thread -DTTT_SANITIZE -DTTT_TSAN
else ifeq ($(BUILD),allocheck)
MODE_FLAGS := -O2 -march=native -DNDEBUG -g -DTTT_ALLOC_CHECK
else
$(error unknown BUILD=$(BUILD))
endif

# TSan needs ASLR off on newer kernels ("unexpected memory mapping").
ifeq ($(BUILD),tsan)
RUNNER := setarch $$(uname -m) -R
endif

CXXFLAGS += $(BASE_FLAGS) $(MODE_FLAGS) $(EXTRA)
LDLIBS   := -lrt -pthread

APP_SRCS := exchange/exchange.cpp \
            sim/agent_sim.cpp sim/lossy_relay.cpp sim/moldcap.cpp sim/replayer.cpp sim/gen_capture.cpp \
            client/client.cpp client/backtest.cpp \
            tools/itchdump.cpp tools/capcompare.cpp tools/itch_file_reader.cpp tools/ctl.cpp \
            tools/bench_spsc.cpp tools/bench_components.cpp
TEST_SRCS := $(wildcard tests/unit/test_*.cpp) $(wildcard tests/component/test_*.cpp)

APP_SRCS := $(foreach s,$(APP_SRCS),$(wildcard $(s)))

bin_of = $(OUT)/bin/$(basename $(notdir $(1)))
APP_BINS  := $(foreach s,$(APP_SRCS),$(call bin_of,$(s)))
TEST_BINS := $(foreach s,$(TEST_SRCS),$(call bin_of,$(s)))

all: apps tests
apps: $(APP_BINS)
tests: $(TEST_BINS)

define LINK_RULE
$(call bin_of,$(1)): $(1)
	@mkdir -p $$(@D)
	@echo "  CXX  $$@"
	@$$(CXX) $$(CXXFLAGS) $$< -o $$@ $$(LDLIBS)
endef
$(foreach s,$(APP_SRCS) $(TEST_SRCS),$(eval $(call LINK_RULE,$(s))))

-include $(wildcard $(OUT)/bin/*.d)

test: tests
	@fail=0; for t in $(TEST_BINS); do \
	  echo "=== $$t"; $(RUNNER) ./$$t || fail=1; \
	done; \
	if [ $$fail = 0 ]; then echo "ALL TESTS PASSED ($(BUILD))"; else echo "SOME TESTS FAILED ($(BUILD))"; exit 1; fi

clean:
	rm -rf build

.PHONY: all apps tests test clean
