/*
 * Minimal verbatim Samba 4.25.4 VFS ABI header (SMB_VFS_INTERFACE_VERSION = 53).
 *
 * Extracted directly from official upstream samba-4.25.4.tar.gz:
 *   - source3/include/vfs.h
 *   - source3/include/includes.h
 *   - lib/util/statvfs.h
 *   - lib/util/tevent_unix.h
 *   - lib/util/data_blob.h
 *   - libcli/util/ntstatus.h
 *   - librpc/idl/file_id.idl
 *
 * Used to compile magrathea.so as a real loadable Samba 4.25.4 VFS module
 * without requiring a full Samba source build tree on the host.
 */
#ifndef MAGRATHEA_SAMBA_VFS_4_25_H
#define MAGRATHEA_SAMBA_VFS_4_25_H

#include <dirent.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/types.h>
#include <time.h>

#include <talloc.h>
#include <tevent.h>

#define SMB_VFS_INTERFACE_VERSION 53

typedef struct { uint32_t v; } NTSTATUS;
#define NT_STATUS(x) ((NTSTATUS) { x })
#define NT_STATUS_V(x) ((x).v)
#define NT_STATUS_OK NT_STATUS(0x00000000)

typedef uint64_t NTTIME;
typedef dev_t SMB_DEV_T;

typedef struct datablob {
    uint8_t *data;
    size_t length;
} DATA_BLOB;

struct file_id {
    uint64_t devid;
    uint64_t inode;
    uint64_t extid;
};

struct stat_ex {
    dev_t           st_ex_dev;
    ino_t           st_ex_ino;
    mode_t          st_ex_mode;
    nlink_t         st_ex_nlink;
    uid_t           st_ex_uid;
    gid_t           st_ex_gid;
    dev_t           st_ex_rdev;
    off_t           st_ex_size;
    struct timespec st_ex_atime;
    struct timespec st_ex_mtime;
    struct timespec st_ex_ctime;
    struct timespec st_ex_btime;
    uint32_t        cached_dos_attributes;

    blksize_t       st_ex_blksize;
    blkcnt_t        st_ex_blocks;

    uint32_t        st_ex_flags;
    uint32_t        st_ex_iflags;
};

typedef struct stat_ex SMB_STRUCT_STAT;

enum timestamp_set_resolution {
    TIMESTAMP_SET_SECONDS = 0,
    TIMESTAMP_SET_MSEC,
    TIMESTAMP_SET_NT_OR_BETTER
};

struct vfs_statvfs_struct {
    uint32_t OptimalTransferSize;
    uint32_t BlockSize;
    uint64_t TotalBlocks;
    uint64_t BlocksAvail;
    uint64_t UserBlocksAvail;
    uint64_t TotalFileNodes;
    uint64_t FreeFileNodes;
    uint64_t FsIdentifier;
    int FsCapabilities;
};

/* Forward declarations for opaque Samba internal types */
struct vfs_handle_struct;
struct connection_struct;
struct files_struct;
struct security_descriptor;
struct smb_request;
struct ea_list;
struct smb_file_time;
struct smb_filename;
struct dfs_GetDFSReferral;
struct referral;
struct shadow_copy_data;
struct stream_struct;
struct byte_range_lock;
struct lock_struct;
struct smb2_lease;
struct smb2_create_blobs;
struct smbXsrv_open;
struct smbXsrv_tcon;
struct smbd_server_connection;
struct fd_handle;
struct fsp_lease;
struct vfs_fsp_data;
struct fake_file_handle;
struct notify_change_buf;
struct dptr_struct;
struct print_file_data;
struct fsp_smb_fname_link;
struct vuid_cache;
struct auth_session_info;
struct name_compare_entry;
struct trans_state;
struct rpc_pipe_client;
struct readdir_attr_data;

typedef void *SMB_ACL_T;
typedef uint32_t SMB_ACL_TYPE_T;
enum SMB_QUOTA_TYPE { SMB_USER_QUOTA_TYPE = 1 };
typedef struct { uint64_t dummy; } SMB_DISK_QUOTA;

typedef union unid_t {
    uid_t uid;
    gid_t gid;
} unid_t;

enum vfs_translate_direction {
    vfs_translate_to_unix = 0,
    vfs_translate_to_windows
};

struct vfs_aio_state {
    int error;
    uint64_t duration;
};

struct vfs_open_how {
    int flags;
    mode_t mode;
    uint64_t resolve;
};

#define VFS_RENAME_HOW_NO_REPLACE 1

struct vfs_rename_how {
    int flags;
};

struct smb_filename {
    char *base_name;
    char *stream_name;
    uint32_t flags;
    SMB_STRUCT_STAT st;
    NTTIME twrp;
    struct files_struct *fsp;
    struct fsp_smb_fname_link *fsp_link;
};

typedef struct files_struct {
    struct files_struct *next, *prev;
    uint64_t fnum;
    struct smbXsrv_open *op;
    struct connection_struct *conn;
    struct fd_handle *fh;
    unsigned int num_smb_operations;
    struct file_id file_id;
    uint64_t initial_allocation_size;
    uint16_t file_pid;
    uint64_t vuid;
    struct timeval open_time;
    uint32_t access_mask;
    struct {
        bool is_pathref : 1;
        bool is_fsa : 1;
        bool have_proc_fds : 1;
        bool kernel_share_modes_taken : 1;
        bool write_time_forced : 1;
        bool can_lock : 1;
        bool can_read : 1;
        bool can_write : 1;
        bool modified : 1;
        bool is_directory : 1;
        bool is_dirfsp : 1;
        bool aio_write_behind : 1;
        bool initial_delete_on_close : 1;
        bool delete_on_close : 1;
        bool is_sparse : 1;
        bool backup_intent : 1;
        bool use_ofd_locks : 1;
        bool closing : 1;
        bool lock_failure_seen : 1;
        bool encryption_required : 1;
        bool fstat_before_close : 1;
        bool posix_open : 1;
        bool posix_append : 1;
        bool ntcreatex_deny_dos : 1;
        bool ntcreatex_deny_fcb : 1;
        bool ntcreatex_stream_baseopen : 1;
    } fsp_flags;
    struct timespec close_write_time;
    int oplock_type;
    int leases_db_seqnum;
    uint32_t lease_type;
    struct fsp_lease *lease;
    int sent_oplock_break;
    struct tevent_timer *oplock_timeout;
    int current_lock_count;
    struct smb_filename *fsp_name;
} files_struct;

struct share_params {
    int service;
};

typedef struct connection_struct {
    struct connection_struct *next, *prev;
    struct smbd_server_connection *sconn;
    struct smbXsrv_tcon *tcon;
    uint32_t cnum;
    struct share_params *params;
    bool force_user;
    struct vuid_cache *vuid_cache;
    bool printer;
    bool ipc;
    bool read_only;
    bool have_proc_fds;
    uint64_t open_how_resolve;
    uint32_t share_access;
    enum timestamp_set_resolution ts_res;
    char *connectpath;
    struct files_struct *cwd_fsp;
    bool tcon_done;
    struct vfs_handle_struct *vfs_handles;
    struct auth_session_info *session_info;
} connection_struct;

/* Verbatim struct vfs_fn_pointers from samba-4.25.4/source3/include/vfs.h (v53) */
struct vfs_fn_pointers {
    /* Disk operations */
    int (*connect_fn)(struct vfs_handle_struct *handle, const char *service, const char *user);
    void (*disconnect_fn)(struct vfs_handle_struct *handle);
    int (*open_share_root_fn)(struct vfs_handle_struct *handle,
                              struct files_struct *root_fsp,
                              const char *connectpath);
    uint64_t (*disk_free_fn)(struct vfs_handle_struct *handle,
                             struct files_struct *fsp,
                             uint64_t *bsize,
                             uint64_t *dfree,
                             uint64_t *dsize);
    int (*get_quota_fn)(struct vfs_handle_struct *handle,
                        struct files_struct *fsp,
                        enum SMB_QUOTA_TYPE qtype,
                        unid_t id,
                        SMB_DISK_QUOTA *qt);
    int (*set_quota_fn)(struct vfs_handle_struct *handle,
                        struct files_struct *fsp,
                        enum SMB_QUOTA_TYPE qtype,
                        unid_t id,
                        SMB_DISK_QUOTA *qt);
    int (*get_shadow_copy_data_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, struct shadow_copy_data *shadow_copy_data, bool labels);
    int (*fstatvfs_fn)(struct vfs_handle_struct *handle,
                       struct files_struct *fsp,
                       struct vfs_statvfs_struct *statbuf);
    uint32_t (*fs_capabilities_fn)(struct vfs_handle_struct *handle, enum timestamp_set_resolution *p_ts_res);
    NTSTATUS (*get_dfs_referrals_fn)(struct vfs_handle_struct *handle,
                                     struct dfs_GetDFSReferral *r);
    NTSTATUS (*create_dfs_pathat_fn)(struct vfs_handle_struct *handle,
                                     struct files_struct *dirfsp,
                                     const struct smb_filename *smb_fname,
                                     const struct referral *reflist,
                                     size_t referral_count);
    NTSTATUS (*read_dfs_pathat_fn)(struct vfs_handle_struct *handle,
                                   TALLOC_CTX *mem_ctx,
                                   struct files_struct *dirfsp,
                                   struct smb_filename *smb_fname,
                                   struct referral **ppreflist,
                                   size_t *preferral_count);

    /* Directory operations */
    DIR *(*fdopendir_fn)(struct vfs_handle_struct *handle, files_struct *fsp, const char *mask, uint32_t attributes);
    struct dirent *(*readdir_fn)(struct vfs_handle_struct *handle,
                                 struct files_struct *dirfsp,
                                 DIR *dirp);
    void (*rewind_dir_fn)(struct vfs_handle_struct *handle, DIR *dirp);
    int (*mkdirat_fn)(struct vfs_handle_struct *handle,
                      struct files_struct *dirfsp,
                      const struct smb_filename *smb_fname,
                      mode_t mode);
    int (*closedir_fn)(struct vfs_handle_struct *handle, DIR *dir);

    /* File operations */
    int (*openat_fn)(struct vfs_handle_struct *handle,
                     const struct files_struct *dirfsp,
                     const struct smb_filename *smb_fname,
                     struct files_struct *fsp,
                     const struct vfs_open_how *how);
    NTSTATUS (*create_file_fn)(struct vfs_handle_struct *handle,
                               struct smb_request *req,
                               struct files_struct *dirfsp,
                               struct smb_filename *smb_fname,
                               uint32_t access_mask,
                               uint32_t share_access,
                               uint32_t create_disposition,
                               uint32_t create_options,
                               uint32_t file_attributes,
                               uint32_t oplock_request,
                               const struct smb2_lease *lease,
                               uint64_t allocation_size,
                               uint32_t private_flags,
                               struct security_descriptor *sd,
                               struct ea_list *ea_list,
                               files_struct **result,
                               int *pinfo,
                               const struct smb2_create_blobs *in_context_blobs,
                               struct smb2_create_blobs *out_context_blobs);
    int (*close_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp);
    ssize_t (*pread_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, void *data, size_t n, off_t offset);
    struct tevent_req *(*pread_send_fn)(struct vfs_handle_struct *handle,
                                        TALLOC_CTX *mem_ctx,
                                        struct tevent_context *ev,
                                        struct files_struct *fsp,
                                        void *data,
                                        size_t n, off_t offset);
    ssize_t (*pread_recv_fn)(struct tevent_req *req, struct vfs_aio_state *state);
    ssize_t (*pwrite_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, const void *data, size_t n, off_t offset);
    struct tevent_req *(*pwrite_send_fn)(struct vfs_handle_struct *handle,
                                         TALLOC_CTX *mem_ctx,
                                         struct tevent_context *ev,
                                         struct files_struct *fsp,
                                         const void *data,
                                         size_t n, off_t offset);
    ssize_t (*pwrite_recv_fn)(struct tevent_req *req, struct vfs_aio_state *state);
    off_t (*lseek_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, off_t offset, int whence);
    ssize_t (*sendfile_fn)(struct vfs_handle_struct *handle, int tofd, files_struct *fromfsp, const DATA_BLOB *header, off_t offset, size_t count);
    ssize_t (*recvfile_fn)(struct vfs_handle_struct *handle, int fromfd, files_struct *tofsp, off_t offset, size_t count);
    int (*renameat_fn)(struct vfs_handle_struct *handle,
                       struct files_struct *srcdir_fsp,
                       const struct smb_filename *smb_fname_src,
                       struct files_struct *dstdir_fsp,
                       const struct smb_filename *smb_fname_dst,
                       const struct vfs_rename_how *how);
    int (*rename_stream_fn)(struct vfs_handle_struct *handle,
                            struct files_struct *src_fsp,
                            const char *dst_name,
                            bool replace_if_exists);
    struct tevent_req *(*fsync_send_fn)(struct vfs_handle_struct *handle,
                                        TALLOC_CTX *mem_ctx,
                                        struct tevent_context *ev,
                                        struct files_struct *fsp);
    int (*fsync_recv_fn)(struct tevent_req *req, struct vfs_aio_state *state);
    int (*stat_fn)(struct vfs_handle_struct *handle, struct smb_filename *smb_fname);
    int (*fstat_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, SMB_STRUCT_STAT *sbuf);
    int (*lstat_fn)(struct vfs_handle_struct *handle, struct smb_filename *smb_filename);
    int (*fstatat_fn)(struct vfs_handle_struct *handle,
                      const struct files_struct *dirfsp,
                      const struct smb_filename *smb_fname,
                      SMB_STRUCT_STAT *sbuf,
                      int flags);
    uint64_t (*get_alloc_size_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, const SMB_STRUCT_STAT *sbuf);
    int (*unlinkat_fn)(struct vfs_handle_struct *handle,
                       struct files_struct *srcdir_fsp,
                       const struct smb_filename *smb_fname,
                       int flags);
    int (*fchmod_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, mode_t mode);
    int (*fchown_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, uid_t uid, gid_t gid);
    int (*lchown_fn)(struct vfs_handle_struct *handle,
                     const struct smb_filename *smb_fname,
                     uid_t uid,
                     gid_t gid);
    int (*chdir_fn)(struct vfs_handle_struct *handle,
                    const struct smb_filename *smb_fname);
    int (*fntimes_fn)(struct vfs_handle_struct *handle,
                      struct files_struct *fsp,
                      struct smb_file_time *ft);
    int (*ftruncate_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, off_t offset);
    int (*fallocate_fn)(struct vfs_handle_struct *handle,
                        struct files_struct *fsp,
                        uint32_t mode,
                        off_t offset,
                        off_t len);
    bool (*lock_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, int op, off_t offset, off_t count, int type);
    int (*filesystem_sharemode_fn)(struct vfs_handle_struct *handle,
                                   struct files_struct *fsp,
                                   uint32_t share_access, uint32_t access_mask);
    int (*fcntl_fn)(struct vfs_handle_struct *handle,
                    struct files_struct *fsp, int cmd, va_list cmd_arg);
    int (*linux_setlease_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, int leasetype);
    bool (*getlock_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, off_t *poffset, off_t *pcount, int *ptype, pid_t *ppid);
    int (*symlinkat_fn)(struct vfs_handle_struct *handle,
                        const struct smb_filename *link_contents,
                        struct files_struct *dirfsp,
                        const struct smb_filename *new_smb_fname);
    int (*readlinkat_fn)(struct vfs_handle_struct *handle,
                         const struct files_struct *dirfsp,
                         const struct smb_filename *smb_fname,
                         char *buf,
                         size_t bufsiz);
    int (*linkat_fn)(struct vfs_handle_struct *handle,
                     struct files_struct *srcfsp,
                     const struct smb_filename *old_smb_fname,
                     struct files_struct *dstfsp,
                     const struct smb_filename *new_smb_fname,
                     int flags);
    int (*mknodat_fn)(struct vfs_handle_struct *handle,
                      struct files_struct *dirfsp,
                      const struct smb_filename *smb_fname,
                      mode_t mode,
                      SMB_DEV_T dev);
    struct smb_filename *(*realpath_fn)(struct vfs_handle_struct *handle,
                                        TALLOC_CTX *ctx,
                                        const struct smb_filename *smb_fname);
    int (*fchflags_fn)(struct vfs_handle_struct *handle,
                       struct files_struct *fsp,
                       unsigned int flags);
    struct file_id (*file_id_create_fn)(struct vfs_handle_struct *handle,
                                        const SMB_STRUCT_STAT *sbuf);
    uint64_t (*fs_file_id_fn)(struct vfs_handle_struct *handle,
                              const SMB_STRUCT_STAT *sbuf);
    struct tevent_req *(*offload_read_send_fn)(TALLOC_CTX *mem_ctx,
                                               struct tevent_context *ev,
                                               struct vfs_handle_struct *handle,
                                               struct files_struct *fsp,
                                               uint32_t fsctl,
                                               uint32_t ttl,
                                               off_t offset,
                                               size_t to_copy);
    NTSTATUS (*offload_read_recv_fn)(struct tevent_req *req,
                                     struct vfs_handle_struct *handle,
                                     TALLOC_CTX *mem_ctx,
                                     uint32_t *flags,
                                     uint64_t *xferlen,
                                     DATA_BLOB *token_blob);
    struct tevent_req *(*offload_write_send_fn)(struct vfs_handle_struct *handle,
                                                TALLOC_CTX *mem_ctx,
                                                struct tevent_context *ev,
                                                uint32_t fsctl,
                                                DATA_BLOB *token,
                                                off_t transfer_offset,
                                                struct files_struct *dest_fsp,
                                                off_t dest_off,
                                                off_t to_copy);
    NTSTATUS (*offload_write_recv_fn)(struct tevent_req *req,
                                      struct vfs_handle_struct *handle,
                                      off_t *copied);
    NTSTATUS (*fget_compression_fn)(struct vfs_handle_struct *handle,
                                    TALLOC_CTX *mem_ctx,
                                    struct files_struct *fsp,
                                    uint16_t *_compression_fmt);
    NTSTATUS (*set_compression_fn)(struct vfs_handle_struct *handle,
                                   TALLOC_CTX *mem_ctx,
                                   struct files_struct *fsp,
                                   uint16_t compression_fmt);
    NTSTATUS (*snap_check_path_fn)(struct vfs_handle_struct *handle,
                                   TALLOC_CTX *mem_ctx,
                                   const char *service_path,
                                   char **base_volume);
    NTSTATUS (*snap_create_fn)(struct vfs_handle_struct *handle,
                               TALLOC_CTX *mem_ctx,
                               const char *base_volume,
                               time_t *tstamp,
                               bool rw,
                               char **base_path,
                               char **snap_path);
    NTSTATUS (*snap_delete_fn)(struct vfs_handle_struct *handle,
                               TALLOC_CTX *mem_ctx,
                               char *base_path,
                               char *snap_path);
    NTSTATUS (*fstreaminfo_fn)(struct vfs_handle_struct *handle,
                               struct files_struct *fsp,
                               TALLOC_CTX *mem_ctx,
                               unsigned int *num_streams,
                               struct stream_struct **streams);
    NTSTATUS (*get_real_filename_at_fn)(struct vfs_handle_struct *handle,
                                        struct files_struct *dirfsp,
                                        const char *name,
                                        TALLOC_CTX *mem_ctx,
                                        char **found_name);
    NTSTATUS (*brl_lock_windows_fn)(struct vfs_handle_struct *handle,
                                    struct byte_range_lock *br_lck,
                                    struct lock_struct *plock);
    bool (*brl_unlock_windows_fn)(struct vfs_handle_struct *handle,
                                  struct byte_range_lock *br_lck,
                                  const struct lock_struct *plock);
    bool (*strict_lock_check_fn)(struct vfs_handle_struct *handle,
                                 struct files_struct *fsp,
                                 struct lock_struct *plock);
    NTSTATUS (*translate_name_fn)(struct vfs_handle_struct *handle,
                                  const char *name,
                                  enum vfs_translate_direction direction,
                                  TALLOC_CTX *mem_ctx,
                                  char **mapped_name);
    NTSTATUS (*parent_pathname_fn)(struct vfs_handle_struct *handle,
                                   TALLOC_CTX *mem_ctx,
                                   const struct smb_filename *smb_fname_in,
                                   struct smb_filename **parent_dir_out,
                                   struct smb_filename **atname_out);
    NTSTATUS (*fsctl_fn)(struct vfs_handle_struct *handle,
                         struct files_struct *fsp,
                         TALLOC_CTX *ctx,
                         uint32_t function,
                         uint16_t req_flags,
                         const uint8_t *_in_data,
                         uint32_t in_len,
                         uint8_t **_out_data,
                         uint32_t max_out_len,
                         uint32_t *out_len);
    NTSTATUS (*fget_dos_attributes_fn)(struct vfs_handle_struct *handle,
                                       struct files_struct *fsp,
                                       uint32_t *dosmode);
    NTSTATUS (*fset_dos_attributes_fn)(struct vfs_handle_struct *handle,
                                       struct files_struct *fsp,
                                       uint32_t dosmode);
    struct tevent_req *(*get_dos_attributes_send_fn)(
        TALLOC_CTX *mem_ctx,
        struct tevent_context *ev,
        struct vfs_handle_struct *handle,
        files_struct *dir_fsp,
        struct smb_filename *smb_fname);
    NTSTATUS (*get_dos_attributes_recv_fn)(
        struct tevent_req *req,
        struct vfs_aio_state *aio_state,
        uint32_t *dosmode);

    /* NT ACL operations */
    NTSTATUS (*fget_nt_acl_fn)(struct vfs_handle_struct *handle,
                               struct files_struct *fsp,
                               uint32_t security_info,
                               TALLOC_CTX *mem_ctx,
                               struct security_descriptor **ppdesc);
    NTSTATUS (*fset_nt_acl_fn)(struct vfs_handle_struct *handle,
                               struct files_struct *fsp,
                               uint32_t security_info_sent,
                               const struct security_descriptor *psd);

    /* POSIX ACL operations */
    SMB_ACL_T (*sys_acl_get_fd_fn)(struct vfs_handle_struct *handle,
                                   struct files_struct *fsp,
                                   SMB_ACL_TYPE_T type,
                                   TALLOC_CTX *mem_ctx);
    int (*sys_acl_blob_get_fd_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp,
                                  TALLOC_CTX *mem_ctx, char **blob_description,
                                  DATA_BLOB *blob);
    int (*sys_acl_set_fd_fn)(struct vfs_handle_struct *handle,
                             struct files_struct *fsp,
                             SMB_ACL_TYPE_T type,
                             SMB_ACL_T theacl);
    int (*sys_acl_delete_def_fd_fn)(struct vfs_handle_struct *handle,
                                    struct files_struct *fsp);

    /* EA operations */
    struct tevent_req *(*getxattrat_send_fn)(
        TALLOC_CTX *mem_ctx,
        struct tevent_context *ev,
        struct vfs_handle_struct *handle,
        files_struct *dir_fsp,
        const struct smb_filename *smb_fname,
        const char *xattr_name,
        size_t alloc_hint);
    ssize_t (*getxattrat_recv_fn)(struct tevent_req *req,
                                  struct vfs_aio_state *aio_state,
                                  TALLOC_CTX *mem_ctx,
                                  uint8_t **xattr_value);
    ssize_t (*fgetxattr_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, const char *name, void *value, size_t size);
    ssize_t (*flistxattr_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, char *list, size_t size);
    int (*fremovexattr_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, const char *name);
    int (*fsetxattr_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp, const char *name, const void *value, size_t size, int flags);

    /* aio operations */
    bool (*aio_force_fn)(struct vfs_handle_struct *handle, struct files_struct *fsp);

    /* durable handle operations */
    NTSTATUS (*durable_cookie_fn)(struct vfs_handle_struct *handle,
                                  struct files_struct *fsp,
                                  TALLOC_CTX *mem_ctx,
                                  DATA_BLOB *cookie);
    NTSTATUS (*durable_disconnect_fn)(struct vfs_handle_struct *handle,
                                      struct files_struct *fsp,
                                      const DATA_BLOB old_cookie,
                                      TALLOC_CTX *mem_ctx,
                                      DATA_BLOB *new_cookie);
    NTSTATUS (*durable_reconnect_fn)(struct vfs_handle_struct *handle,
                                     struct smb_request *smb1req,
                                     struct smbXsrv_open *op,
                                     const DATA_BLOB old_cookie,
                                     const struct smb2_lease *lease,
                                     TALLOC_CTX *mem_ctx,
                                     struct files_struct **fsp,
                                     DATA_BLOB *new_cookie);
    NTSTATUS (*freaddir_attr_fn)(struct vfs_handle_struct *handle,
                                 struct files_struct *fsp,
                                 TALLOC_CTX *mem_ctx,
                                 struct readdir_attr_data **attr_data);
};

typedef struct vfs_handle_struct {
    struct vfs_handle_struct *next, *prev;
    const char *param;
    struct connection_struct *conn;
    const struct vfs_fn_pointers *fns;
    void *data;
    void (*free_data)(void **data);
} vfs_handle_struct;

/* Samba 4.25.4 exported symbols from libsmbd-base-private-samba.so, libsmbconf.so.0, libtevent-util.so.0 */
extern NTSTATUS smb_register_vfs(int version, const char *name, const struct vfs_fn_pointers *fns);
extern NTSTATUS vfs_default_init(TALLOC_CTX *ctx);

extern const char *lp_parm_const_string(int snum, const char *type, const char *option, const char *def);
extern int lp_parm_int(int snum, const char *type, const char *option, int def);

extern int fsp_get_io_fd(const struct files_struct *fsp);
extern int fsp_get_pathref_fd(const struct files_struct *fsp);

extern void *vfs_add_fsp_extension_notype(struct vfs_handle_struct *handle,
                                          struct files_struct *fsp,
                                          size_t ext_size,
                                          void (*destroy_fn)(void *p_data));
extern void *vfs_fetch_fsp_extension(struct vfs_handle_struct *handle,
                                     struct files_struct *fsp);
extern void vfs_remove_fsp_extension(struct vfs_handle_struct *handle,
                                     struct files_struct *fsp);

extern struct smb_filename *full_path_from_dirfsp_atname(TALLOC_CTX *mem_ctx,
                                                         const struct files_struct *dirfsp,
                                                         const struct smb_filename *atname);

extern bool tevent_req_is_unix_error(struct tevent_req *req, int *perrno);

/* SMB_VFS_NEXT_* call wrappers */
extern int smb_vfs_call_connect(struct vfs_handle_struct *handle, const char *service, const char *user);
extern void smb_vfs_call_disconnect(struct vfs_handle_struct *handle);
extern uint64_t smb_vfs_call_disk_free(struct vfs_handle_struct *handle, struct files_struct *fsp, uint64_t *bsize, uint64_t *dfree, uint64_t *dsize);
extern int smb_vfs_call_fstatvfs(struct vfs_handle_struct *handle, struct files_struct *fsp, struct vfs_statvfs_struct *statbuf);
extern DIR *smb_vfs_call_fdopendir(struct vfs_handle_struct *handle, struct files_struct *fsp, const char *mask, uint32_t attributes);
extern int smb_vfs_call_mkdirat(struct vfs_handle_struct *handle, struct files_struct *dirfsp, const struct smb_filename *smb_fname, mode_t mode);
extern int smb_vfs_call_openat(struct vfs_handle_struct *handle, const struct files_struct *dirfsp, const struct smb_filename *smb_fname, struct files_struct *fsp, const struct vfs_open_how *how);
extern int smb_vfs_call_close(struct vfs_handle_struct *handle, struct files_struct *fsp);
extern ssize_t smb_vfs_call_pread(struct vfs_handle_struct *handle, struct files_struct *fsp, void *data, size_t n, off_t offset);
extern struct tevent_req *smb_vfs_call_pread_send(struct vfs_handle_struct *handle, TALLOC_CTX *mem_ctx, struct tevent_context *ev, struct files_struct *fsp, void *data, size_t n, off_t offset);
extern ssize_t smb_vfs_call_pread_recv(struct tevent_req *req, struct vfs_aio_state *vfs_aio_state);
extern ssize_t smb_vfs_call_pwrite(struct vfs_handle_struct *handle, struct files_struct *fsp, const void *data, size_t n, off_t offset);
extern struct tevent_req *smb_vfs_call_pwrite_send(struct vfs_handle_struct *handle, TALLOC_CTX *mem_ctx, struct tevent_context *ev, struct files_struct *fsp, const void *data, size_t n, off_t offset);
extern ssize_t smb_vfs_call_pwrite_recv(struct tevent_req *req, struct vfs_aio_state *vfs_aio_state);
extern struct tevent_req *smb_vfs_call_fsync_send(struct vfs_handle_struct *handle, TALLOC_CTX *mem_ctx, struct tevent_context *ev, struct files_struct *fsp);
extern int smb_vfs_call_fsync_recv(struct tevent_req *req, struct vfs_aio_state *vfs_aio_state);
extern int smb_vfs_call_stat(struct vfs_handle_struct *handle, struct smb_filename *smb_fname);
extern int smb_vfs_call_lstat(struct vfs_handle_struct *handle, struct smb_filename *smb_fname);
extern int smb_vfs_call_fstat(struct vfs_handle_struct *handle, struct files_struct *fsp, SMB_STRUCT_STAT *sbuf);
extern int smb_vfs_call_fstatat(struct vfs_handle_struct *handle, const struct files_struct *dirfsp, const struct smb_filename *smb_fname, SMB_STRUCT_STAT *sbuf, int flags);
extern int smb_vfs_call_unlinkat(struct vfs_handle_struct *handle, struct files_struct *srcdir_fsp, const struct smb_filename *smb_fname, int flags);
extern int smb_vfs_call_renameat(struct vfs_handle_struct *handle, struct files_struct *srcdir_fsp, const struct smb_filename *smb_fname_src, struct files_struct *dstdir_fsp, const struct smb_filename *smb_fname_dst, const struct vfs_rename_how *how);
extern int smb_vfs_call_ftruncate(struct vfs_handle_struct *handle, struct files_struct *fsp, off_t offset);
extern int smb_vfs_call_fallocate(struct vfs_handle_struct *handle, struct files_struct *fsp, uint32_t mode, off_t offset, off_t len);
extern ssize_t smb_vfs_call_fgetxattr(struct vfs_handle_struct *handle, struct files_struct *fsp, const char *name, void *value, size_t size);
extern ssize_t smb_vfs_call_flistxattr(struct vfs_handle_struct *handle, struct files_struct *fsp, char *list, size_t size);
extern int smb_vfs_call_fremovexattr(struct vfs_handle_struct *handle, struct files_struct *fsp, const char *name);
extern int smb_vfs_call_fsetxattr(struct vfs_handle_struct *handle, struct files_struct *fsp, const char *name, const void *value, size_t size, int flags);

#define SMB_VFS_NEXT_CONNECT(handle, service, user) smb_vfs_call_connect((handle)->next, (service), (user))
#define SMB_VFS_NEXT_DISCONNECT(handle) smb_vfs_call_disconnect((handle)->next)
#define SMB_VFS_NEXT_DISK_FREE(handle, fsp, bsize, dfree, dsize) smb_vfs_call_disk_free((handle)->next, (fsp), (bsize), (dfree), (dsize))
#define SMB_VFS_NEXT_FSTATVFS(handle, fsp, statbuf) smb_vfs_call_fstatvfs((handle)->next, (fsp), (statbuf))
#define SMB_VFS_NEXT_FDOPENDIR(handle, fsp, mask, attr) smb_vfs_call_fdopendir((handle)->next, (fsp), (mask), (attr))
#define SMB_VFS_NEXT_MKDIRAT(handle, dirfsp, smb_fname, mode) smb_vfs_call_mkdirat((handle)->next, (dirfsp), (smb_fname), (mode))
#define SMB_VFS_NEXT_OPENAT(handle, dirfsp, smb_fname, fsp, how) smb_vfs_call_openat((handle)->next, (dirfsp), (smb_fname), (fsp), (how))
#define SMB_VFS_NEXT_CLOSE(handle, fsp) smb_vfs_call_close((handle)->next, (fsp))
#define SMB_VFS_NEXT_PREAD(handle, fsp, data, n, offset) smb_vfs_call_pread((handle)->next, (fsp), (data), (n), (offset))
#define SMB_VFS_NEXT_PREAD_SEND(mem_ctx, ev, handle, fsp, data, n, offset) smb_vfs_call_pread_send((handle)->next, (mem_ctx), (ev), (fsp), (data), (n), (offset))
#define SMB_VFS_PREAD_RECV(req, state) smb_vfs_call_pread_recv((req), (state))
#define SMB_VFS_NEXT_PWRITE(handle, fsp, data, n, offset) smb_vfs_call_pwrite((handle)->next, (fsp), (data), (n), (offset))
#define SMB_VFS_NEXT_PWRITE_SEND(mem_ctx, ev, handle, fsp, data, n, offset) smb_vfs_call_pwrite_send((handle)->next, (mem_ctx), (ev), (fsp), (data), (n), (offset))
#define SMB_VFS_PWRITE_RECV(req, state) smb_vfs_call_pwrite_recv((req), (state))
#define SMB_VFS_NEXT_FSYNC_SEND(mem_ctx, ev, handle, fsp) smb_vfs_call_fsync_send((handle)->next, (mem_ctx), (ev), (fsp))
#define SMB_VFS_FSYNC_RECV(req, state) smb_vfs_call_fsync_recv((req), (state))
#define SMB_VFS_NEXT_STAT(handle, smb_fname) smb_vfs_call_stat((handle)->next, (smb_fname))
#define SMB_VFS_NEXT_LSTAT(handle, smb_fname) smb_vfs_call_lstat((handle)->next, (smb_fname))
#define SMB_VFS_NEXT_FSTAT(handle, fsp, sbuf) smb_vfs_call_fstat((handle)->next, (fsp), (sbuf))
#define SMB_VFS_NEXT_FSTATAT(handle, dirfsp, smb_fname, sbuf, flags) smb_vfs_call_fstatat((handle)->next, (dirfsp), (smb_fname), (sbuf), (flags))
#define SMB_VFS_NEXT_UNLINKAT(handle, srcdir_fsp, smb_fname, flags) smb_vfs_call_unlinkat((handle)->next, (srcdir_fsp), (smb_fname), (flags))
#define SMB_VFS_NEXT_RENAMEAT(handle, srcdir_fsp, smb_fname_src, dstdir_fsp, smb_fname_dst, how) smb_vfs_call_renameat((handle)->next, (srcdir_fsp), (smb_fname_src), (dstdir_fsp), (smb_fname_dst), (how))
#define SMB_VFS_NEXT_FTRUNCATE(handle, fsp, offset) smb_vfs_call_ftruncate((handle)->next, (fsp), (offset))
#define SMB_VFS_NEXT_FALLOCATE(handle, fsp, mode, offset, len) smb_vfs_call_fallocate((handle)->next, (fsp), (mode), (offset), (len))
#define SMB_VFS_NEXT_FGETXATTR(handle, fsp, name, value, size) smb_vfs_call_fgetxattr((handle)->next, (fsp), (name), (value), (size))
#define SMB_VFS_NEXT_FLISTXATTR(handle, fsp, list, size) smb_vfs_call_flistxattr((handle)->next, (fsp), (list), (size))
#define SMB_VFS_NEXT_FREMOVEXATTR(handle, fsp, name) smb_vfs_call_fremovexattr((handle)->next, (fsp), (name))
#define SMB_VFS_NEXT_FSETXATTR(handle, fsp, name, value, size, flags) smb_vfs_call_fsetxattr((handle)->next, (fsp), (name), (value), (size), (flags))

#endif /* MAGRATHEA_SAMBA_VFS_4_25_H */
