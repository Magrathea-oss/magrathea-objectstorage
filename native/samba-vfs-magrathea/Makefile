CC ?= cc
CFLAGS ?= -std=c11 -Wall -Wextra -Werror -O1 -g -pthread
SANITIZER_FLAGS ?= -fsanitize=address,undefined -fno-omit-frame-pointer

SAMBA_LIB_DIR ?= /usr/lib/samba
TALLOC_CFLAGS := $(shell pkg-config --cflags talloc tevent 2>/dev/null)
TALLOC_LIBS := $(shell pkg-config --libs talloc tevent 2>/dev/null || echo "-ltalloc -ltevent")
SMBCLIENT_CFLAGS := $(shell pkg-config --cflags smbclient 2>/dev/null || echo "-I/usr/include/samba-4.0")
SMBCLIENT_LIBS := $(shell pkg-config --libs smbclient 2>/dev/null || echo "-lsmbclient")

SRCS = magrathea_vfs_bridge.c vfs_magrathea.c

.PHONY: all shared client samba-module probe test-asan clean

all: libmagrathea_vfs_bridge.a libmagrathea_vfs.so timemachine_vfs_backup_client magrathea.so smbc_random_io_probe

libmagrathea_vfs_bridge.a: $(SRCS) magrathea_vfs_bridge.h
	$(CC) $(CFLAGS) -fPIC -c magrathea_vfs_bridge.c -o magrathea_vfs_bridge.o
	$(CC) $(CFLAGS) -fPIC -c vfs_magrathea.c -o vfs_magrathea.o
	ar rcs $@ magrathea_vfs_bridge.o vfs_magrathea.o

libmagrathea_vfs.so: libmagrathea_vfs_bridge.a
	$(CC) $(CFLAGS) -shared -fPIC magrathea_vfs_bridge.o vfs_magrathea.o -o $@

timemachine_vfs_backup_client: timemachine_vfs_backup_client.c libmagrathea_vfs.so magrathea_vfs_bridge.h
	$(CC) $(CFLAGS) timemachine_vfs_backup_client.c -L. -lmagrathea_vfs -Wl,-rpath,'$$ORIGIN' -o $@

magrathea.so: magrathea_vfs_bridge.c vfs_magrathea.c magrathea_vfs_bridge.h samba_vfs_4_25.h vfs_magrathea.version
	$(CC) $(CFLAGS) -fPIC -c magrathea_vfs_bridge.c -o magrathea_vfs_bridge.o
	$(CC) $(CFLAGS) $(TALLOC_CFLAGS) -DMAGRATHEA_BUILD_SAMBA_MODULE -fPIC -c vfs_magrathea.c -o vfs_magrathea_smbd.o
	$(CC) $(CFLAGS) -shared -fPIC magrathea_vfs_bridge.o vfs_magrathea_smbd.o \
		-Wl,--version-script=vfs_magrathea.version \
		-Wl,-rpath,$(SAMBA_LIB_DIR) -L$(SAMBA_LIB_DIR) \
		-lsmbd-base-private-samba -lsmbconf -ltevent-util $(TALLOC_LIBS) \
		-o $@

smbc_random_io_probe: smbc_random_io_probe.c
	$(CC) $(CFLAGS) $(SMBCLIENT_CFLAGS) smbc_random_io_probe.c $(SMBCLIENT_LIBS) -o $@

test-asan: $(SRCS) test_vfs_native.c magrathea_vfs_bridge.h
	$(CC) $(CFLAGS) $(SANITIZER_FLAGS) $(SRCS) test_vfs_native.c -o test_vfs_native_asan
	./test_vfs_native_asan

clean:
	rm -f *.o *.a *.so test_vfs_native_asan timemachine_vfs_backup_client smbc_random_io_probe
