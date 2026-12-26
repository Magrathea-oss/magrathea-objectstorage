#include "magrathea_vfs_bridge.h"

#include <stddef.h>

/**
 * Samba VFS module binding for Magrathea Object Storage (G11, ADR 0124).
 *
 * Build modes:
 *  - Default standalone bridge ABI: builds and verifies cleanly with Clang ASan/UBSan
 *    without requiring Samba internal source-tree headers (source3/include/vfs.h).
 *  - Full smbd loadable module (-DMAGRATHEA_WITH_SAMBA_SOURCE_TREE): binds directly to
 *    Samba's vfs_fn_pointers and samba_init_module() against a matching Samba 4.25.x tree.
 */

typedef struct {
    const char *module_name;
    const char *protocol_version;
    const char *abi_mode;
    magrathea_vfs_status_t (*stat_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, magrathea_vfs_stat_t *);
    magrathea_vfs_status_t (*pread_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, int64_t, uint8_t *, size_t *);
    magrathea_vfs_status_t (*pwrite_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, const uint8_t *, size_t, const char *);
    magrathea_vfs_status_t (*rename_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, const char *, const char *);
    magrathea_vfs_status_t (*unlink_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, const char *);
    magrathea_vfs_status_t (*lock_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, char *, size_t);
    magrathea_vfs_status_t (*unlock_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, const char *);
} magrathea_samba_vfs_table_t;

const magrathea_samba_vfs_table_t *magrathea_samba_vfs_get_table(void);

static const magrathea_samba_vfs_table_t MAGRATHEA_VFS_TABLE = {
    .module_name = "vfs_magrathea",
    .protocol_version = MAGRATHEA_VFS_PROTOCOL_VERSION,
#ifdef MAGRATHEA_WITH_SAMBA_SOURCE_TREE
    .abi_mode = "smbd-source-tree",
#else
    .abi_mode = "bridge-verified-pending-smbd-source-tree",
#endif
    .stat_fn = magrathea_vfs_stat,
    .pread_fn = magrathea_vfs_pread,
    .pwrite_fn = magrathea_vfs_pwrite,
    .rename_fn = magrathea_vfs_rename,
    .unlink_fn = magrathea_vfs_unlink,
    .lock_fn = magrathea_vfs_acquire_lock,
    .unlock_fn = magrathea_vfs_release_lock,
};

const magrathea_samba_vfs_table_t *magrathea_samba_vfs_get_table(void) {
    return &MAGRATHEA_VFS_TABLE;
}
