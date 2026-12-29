CC ?= cc
CFLAGS ?= -std=c11 -Wall -Wextra -Werror -O1 -g
SANITIZER_FLAGS ?= -fsanitize=address,undefined -fno-omit-frame-pointer

SRCS = magrathea_vfs_bridge.c vfs_magrathea.c

.PHONY: all shared client test-asan clean

all: libmagrathea_vfs_bridge.a libmagrathea_vfs.so timemachine_vfs_backup_client

libmagrathea_vfs_bridge.a: $(SRCS) magrathea_vfs_bridge.h
	$(CC) $(CFLAGS) -fPIC -c magrathea_vfs_bridge.c -o magrathea_vfs_bridge.o
	$(CC) $(CFLAGS) -fPIC -c vfs_magrathea.c -o vfs_magrathea.o
	ar rcs $@ magrathea_vfs_bridge.o vfs_magrathea.o

libmagrathea_vfs.so: libmagrathea_vfs_bridge.a
	$(CC) $(CFLAGS) -shared -fPIC magrathea_vfs_bridge.o vfs_magrathea.o -o $@

timemachine_vfs_backup_client: timemachine_vfs_backup_client.c libmagrathea_vfs.so magrathea_vfs_bridge.h
	$(CC) $(CFLAGS) timemachine_vfs_backup_client.c -L. -lmagrathea_vfs -Wl,-rpath,'$$ORIGIN' -o $@

test-asan: $(SRCS) test_vfs_native.c magrathea_vfs_bridge.h
	$(CC) $(CFLAGS) $(SANITIZER_FLAGS) $(SRCS) test_vfs_native.c -o test_vfs_native_asan
	./test_vfs_native_asan

clean:
	rm -f *.o *.a *.so test_vfs_native_asan timemachine_vfs_backup_client
