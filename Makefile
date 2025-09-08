GO := go

# Build the following commands.  This assumes that each command
# CMDNAME is in the directory cmd/CMDNAME, and can be built by
# changing to that directory and running go build.
COMMANDS := server client_set client_get

# These commands are tests provided in the given code
TESTCOMMANDS := checkconfig

# This rule turns COMMANDS into executable filenames, do not change.
# You don't need to understand this.
CMDFILES := $(shell for word in $(COMMANDS) $(TESTCOMMANDS); do echo cmd/$$word/$$word; done)

# Running the command `make` with no arguments should build the
# commands specified in $(COMMANDS).  This is for your convenience,
# you can also build them with `go build`.
#
# The body of this rule is a shell script that loops through every
# command defined in COMMANDS and builds it with go build.  Shell
# scripts embedded in Makefiles have somewhat strange parsing rules
# due to the way that Make works; see `info make` for more
# information.
all:
	@for cmd in $(COMMANDS); do                             \
	    echo "Building $$cmd";                              \
	    (cd cmd/$$cmd; go build);                           \
        done

submission:
	@echo "No submission packaging in standalone mode"

giventest:
	@for cmd in checkconfig client_set; do \
	    echo "Building $$cmd";             \
	    (cd cmd/$$cmd && go build);        \
	done
	@echo "Given config checker built"

# If you don't want to wait for the binaries to build every time you
# run make test, you can remove "all" from the following line, or
# replace it with only those binaries needed in your testing.
test: all
	$(GO) test ./tests
	$(GO) test ./pkg/raft

clean:
	rm -f $(CMDFILES) raftm.tar
	find . -name '*~' -delete

.PHONY: all clean submission giventest test
