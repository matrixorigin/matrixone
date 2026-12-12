# C tests of the paged bitmap (../pbitmap.c), built against that source alone.
UNAME_S := $(shell uname -s)
CFLAGS := -I.. -g -O2 -Wall -Werror
LDFLAGS := -lpthread -lm

all: test_pbitmap.exe test_pbitmap_comb.exe

test_pbitmap.exe: test_pbitmap.c ../pbitmap.c ../pbitmap.h
	$(CC) $(CFLAGS) -o $@ test_pbitmap.c ../pbitmap.c $(LDFLAGS)

test_pbitmap_comb.exe: test_pbitmap_comb.c ../pbitmap.c ../pbitmap.h
	$(CC) $(CFLAGS) -o $@ test_pbitmap_comb.c ../pbitmap.c $(LDFLAGS)

test: all
	./test_pbitmap.exe
	./test_pbitmap_comb.exe

clean:
	rm -rf *.exe *.exe.dSYM
