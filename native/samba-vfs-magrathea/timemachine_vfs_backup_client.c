#include "magrathea_vfs_bridge.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>

/**
 * Concrete macOS Time Machine (.sparsebundle) multi-pass backup AND full restore client linked
 * dynamically against libmagrathea_vfs.so and speaking framed TCP (MVFS1) directly to Magrathea's
 * Samba VFS Gateway over the pure S3 application layer (ADR 0136).
 *
 * Usage:
 *   Backup:  ./timemachine_vfs_backup_client <host> <port> <bucket> <gw_id> <gw_cred> <subject> <subject_secret>
 *   Restore: ./timemachine_vfs_backup_client <host> <port> <bucket> <gw_id> <gw_cred> <subject> <subject_secret> --restore <target_dir>
 */

#define BAND_BYTES (8U * 1024U * 1024U)       /* Authentic 8 MiB macOS Time Machine sparsebundle band */
#define PART_CHUNK_BYTES (4U * 1024U * 1024U) /* 4 MiB multipart upload chunk */
#define DELTA_OFFSET (2U * 1024U * 1024U)     /* 2 MiB offset inside bands/1 */
#define DELTA_BYTES (512U * 1024U)            /* 512 KiB modified APFS block delta */

static void fill_band_pattern(uint8_t *buf, size_t len, uint32_t band_id, uint32_t generation) {
    for (size_t i = 0; i < len; ++i) {
        uint32_t mix = (uint32_t)(i * 2654435761U) ^ (band_id * 40503U) ^ (generation * 65537U);
        buf[i] = (uint8_t)((mix >> 16) ^ (mix & 0xffU));
    }
}

static void require_ok(magrathea_vfs_status_t st, const char *step) {
    if (st != MAGRATHEA_VFS_OK) {
        fprintf(stderr, "TIMEMACHINE_BACKUP_FAIL step=%s status=%d\n", step, (int)st);
        exit(2);
    }
}

static void upload_8mib_band_multipart(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *del,
    const char *band_path,
    const uint8_t *band_data) {
    char upload_id[128] = {0};
    char etag1[128] = {0};
    char etag2[128] = {0};
    char final_etag[128] = {0};

    require_ok(magrathea_vfs_multipart_init(
        client, del, band_path, "PLAIN", NULL, upload_id, sizeof(upload_id)),
        "multipart_init_band");
    require_ok(magrathea_vfs_multipart_upload_part(
        client, del, band_path, upload_id, 1, band_data, PART_CHUNK_BYTES, etag1, sizeof(etag1)),
        "multipart_part1");
    require_ok(magrathea_vfs_multipart_upload_part(
        client, del, band_path, upload_id, 2, band_data + PART_CHUNK_BYTES, PART_CHUNK_BYTES, etag2, sizeof(etag2)),
        "multipart_part2");

    char csv[320];
    snprintf(csv, sizeof(csv), "1:%s,2:%s", etag1, etag2);
    require_ok(magrathea_vfs_multipart_complete(
        client, del, band_path, upload_id, csv, NULL, final_etag, sizeof(final_etag)),
        "multipart_complete_band");
}

static void write_local_file(const char *dir, const char *rel, const uint8_t *buf, size_t len) {
    char full[1024];
    snprintf(full, sizeof(full), "%s/%s", dir, rel);
    FILE *fp = fopen(full, "wb");
    if (!fp || (len > 0 && fwrite(buf, 1, len, fp) != len)) {
        if (fp) fclose(fp);
        fprintf(stderr, "TIMEMACHINE_RESTORE_LOCAL_WRITE_FAIL path=%s\n", full);
        exit(2);
    }
    fclose(fp);
}

static int run_full_restore(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *del,
    const char *bucket,
    const char *restore_root) {
    char bundle_dir[768];
    char bands_dir[800];
    snprintf(bundle_dir, sizeof(bundle_dir), "%s/MacBookPro.sparsebundle", restore_root);
    snprintf(bands_dir, sizeof(bands_dir), "%s/MacBookPro.sparsebundle/bands", restore_root);
    mkdir(restore_root, 0755);
    mkdir(bundle_dir, 0755);
    mkdir(bands_dir, 0755);

    /* 1. Verify bundle metadata files & FinderInfo xattr */
    uint8_t xattr_buf[64];
    size_t xattr_len = sizeof(xattr_buf);
    require_ok(magrathea_vfs_getxattr(
        client, del, "/MacBookPro.sparsebundle/Info.plist",
        "com.apple.FinderInfo", xattr_buf, &xattr_len),
        "restore_getxattr_finder_info");
    if (xattr_len != 32 || memcmp(xattr_buf, "BNDLTMAC", 8) != 0) {
        fprintf(stderr, "Restore FinderInfo xattr mismatch\n");
        return 2;
    }

    const char *meta_files[] = {
        "Info.plist",
        "Info.bckup",
        "token",
        "com.apple.TimeMachine.MachineID.plist",
        "com.apple.TimeMachine.SnapshotHistory.plist"
    };
    for (size_t i = 0; i < 5; ++i) {
        char remote_path[256];
        char local_rel[256];
        snprintf(remote_path, sizeof(remote_path), "/MacBookPro.sparsebundle/%s", meta_files[i]);
        snprintf(local_rel, sizeof(local_rel), "MacBookPro.sparsebundle/%s", meta_files[i]);
        magrathea_vfs_stat_t st;
        require_ok(magrathea_vfs_stat(client, del, remote_path, &st), "restore_stat_meta");
        if (!st.exists || st.size_bytes == 0 || st.size_bytes > 65536) {
            fprintf(stderr, "Restore missing or invalid metadata file: %s\n", remote_path);
            return 2;
        }
        uint8_t mbuf[65536];
        size_t mlen = (size_t)st.size_bytes;
        require_ok(magrathea_vfs_pread(client, del, remote_path, 0LL, mbuf, &mlen), "restore_pread_meta");
        if (mlen != (size_t)st.size_bytes) {
            fprintf(stderr, "Short metadata restore on %s\n", remote_path);
            return 2;
        }
        write_local_file(restore_root, local_rel, mbuf, mlen);
    }

    /* 2. Enumerate bands/ and verify pruned band 2 & lock do not exist */
    magrathea_vfs_stat_t pruned_check;
    require_ok(magrathea_vfs_stat(client, del, "/MacBookPro.sparsebundle/bands/2", &pruned_check),
        "restore_check_pruned_band2");
    if (pruned_check.exists) {
        fprintf(stderr, "Pruned band 2 unexpectedly present during restore\n");
        return 2;
    }

    char dir_listing[4096];
    size_t dir_len = sizeof(dir_listing);
    char next_tok[128] = {0};
    require_ok(magrathea_vfs_listdir(
        client, del, "/MacBookPro.sparsebundle/bands", 100, "",
        dir_listing, &dir_len, next_tok, sizeof(next_tok)),
        "restore_listdir_bands");

    /* 3. Stream-restore all 4 active 8 MiB bands (0, 1, 3, 4 = 32 MiB) & verify bit-for-bit */
    const uint32_t active_bands[4] = {0U, 1U, 3U, 4U};
    uint8_t *restored = (uint8_t *)malloc(BAND_BYTES);
    uint8_t *expected = (uint8_t *)malloc(BAND_BYTES);
    uint8_t *delta = (uint8_t *)malloc(DELTA_BYTES);
    if (!restored || !expected || !delta) {
        return 2;
    }

    for (size_t idx = 0; idx < 4; ++idx) {
        uint32_t b = active_bands[idx];
        char remote_band[128];
        char local_band[128];
        snprintf(remote_band, sizeof(remote_band), "/MacBookPro.sparsebundle/bands/%x", b);
        snprintf(local_band, sizeof(local_band), "MacBookPro.sparsebundle/bands/%x", b);

        size_t first_half = PART_CHUNK_BYTES;
        size_t second_half = PART_CHUNK_BYTES;
        require_ok(magrathea_vfs_pread(client, del, remote_band, 0LL, restored, &first_half),
            "restore_pread_band_half1");
        require_ok(magrathea_vfs_pread(
            client, del, remote_band, (int64_t)PART_CHUNK_BYTES, restored + PART_CHUNK_BYTES, &second_half),
            "restore_pread_band_half2");
        if (first_half != PART_CHUNK_BYTES || second_half != PART_CHUNK_BYTES) {
            fprintf(stderr, "Short band restore on %s\n", remote_band);
            return 2;
        }

        uint32_t gen = (b == 4U) ? 2U : 1U;
        fill_band_pattern(expected, BAND_BYTES, b, gen);
        if (b == 1U) {
            fill_band_pattern(delta, DELTA_BYTES, 1U, 2U);
            memcpy(expected + DELTA_OFFSET, delta, DELTA_BYTES);
        }
        if (memcmp(restored, expected, BAND_BYTES) != 0) {
            fprintf(stderr, "Bit-for-bit restore verification failed on %s\n", remote_band);
            return 2;
        }
        write_local_file(restore_root, local_band, restored, BAND_BYTES);
    }

    free(delta);
    free(expected);
    free(restored);
    printf("TIMEMACHINE_SPARSEBUNDLE_RESTORE_OK bucket=%s restored_bands=0,1,3,4 bytes=33554432\n", bucket);
    return 0;
}

int main(int argc, char **argv) {
    if (argc < 8) {
        fprintf(stderr, "Usage: %s <host> <port> <bucket> <gw_id> <gw_cred> <subject> <secret>\n", argv[0]);
        return 1;
    }
    const char *host = argv[1];
    uint16_t port = (uint16_t)atoi(argv[2]);
    const char *bucket = argv[3];
    const char *gw_id = argv[4];
    const char *gw_cred = argv[5];
    const char *subject = argv[6];
    const char *secret = argv[7];

    magrathea_vfs_config_t cfg = {
        .gateway_host = host,
        .gateway_port = port,
        .bucket = bucket,
        .gateway_principal_id = gw_id,
        .gateway_credential = gw_cred,
        .timeout_ms = 15000U,
        .max_chunk_bytes = BAND_BYTES
    };
    magrathea_vfs_client_t *client = magrathea_vfs_client_create(&cfg);
    if (!client) {
        fprintf(stderr, "Failed to create VFS client\n");
        return 2;
    }

    int64_t now = (int64_t)time(NULL);
    magrathea_vfs_delegation_t del;
    require_ok(magrathea_vfs_sign_delegation(
        secret, gw_id, subject, now - 5, now + 600, "tm-backup-session-01", &del, gw_cred),
        "sign_delegation");

    if (argc >= 10 && strcmp(argv[8], "--restore") == 0) {
        int rc = run_full_restore(client, &del, bucket, argv[9]);
        magrathea_vfs_client_destroy(client);
        return rc;
    }

    /* ── PASS 1: Share root check, Time Machine marker, Bundle directories & Exclusive lock ── */
    magrathea_vfs_stat_t root_stat;
    require_ok(magrathea_vfs_stat(client, &del, "/", &root_stat), "stat_share_root");
    if (!root_stat.exists || !root_stat.is_directory) {
        fprintf(stderr, "Share bucket root does not exist\n");
        return 2;
    }

    const uint8_t tm_supported[] = "";
    require_ok(magrathea_vfs_pwrite(
        client, &del, "/.com.apple.timemachine.supported", tm_supported, 0, NULL),
        "write_tm_supported_marker");

    require_ok(magrathea_vfs_mkdir(client, &del, "/MacBookPro.sparsebundle"), "mkdir_bundle");
    require_ok(magrathea_vfs_mkdir(client, &del, "/MacBookPro.sparsebundle/bands"), "mkdir_bands");

    /* Exclusive lock acquisition (O_CREAT | O_EXCL -> S3 PutObject If-None-Match: *) */
    const char *lock_payload = "host=MacBookPro.local;pid=4242;state=backing-up\n";
    require_ok(magrathea_vfs_pwrite_exclusive(
        client, &del, "/MacBookPro.sparsebundle/lock",
        (const uint8_t *)lock_payload, strlen(lock_payload)),
        "acquire_exclusive_bundle_lock");

    /* Competing concurrent Time Machine session MUST be rejected with ALREADY_EXISTS (-11) */
    magrathea_vfs_status_t competing = magrathea_vfs_pwrite_exclusive(
        client, &del, "/MacBookPro.sparsebundle/lock",
        (const uint8_t *)"competing", 9);
    if (competing != MAGRATHEA_VFS_ERR_ALREADY_EXISTS) {
        fprintf(stderr, "Expected ALREADY_EXISTS (-11) on competing bundle lock, got %d\n", (int)competing);
        return 2;
    }

    /* Info.plist atomic write (.tmp + Apple FinderInfo xattr + rename) + Info.bckup + token */
    const char *info_plist =
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
        "<plist version=\"1.0\"><dict>\n"
        "  <key>CFBundleInfoDictionaryVersion</key><string>6.0</string>\n"
        "  <key>band-size</key><integer>8388608</integer>\n"
        "  <key>bundle-backingstore-version</key><integer>1</integer>\n"
        "  <key>diskimage-bundle-type</key><string>com.apple.diskimage.sparsebundle</string>\n"
        "  <key>size</key><integer>107374182400</integer>\n"
        "</dict></plist>\n";
    require_ok(magrathea_vfs_pwrite(
        client, &del, "/MacBookPro.sparsebundle/Info.plist.tmp",
        (const uint8_t *)info_plist, strlen(info_plist), NULL),
        "write_info_plist_tmp");

    uint8_t finder_info[32];
    memset(finder_info, 0, sizeof(finder_info));
    memcpy(finder_info, "BNDLTMAC", 8);
    require_ok(magrathea_vfs_setxattr(
        client, &del, "/MacBookPro.sparsebundle/Info.plist.tmp",
        "com.apple.FinderInfo", finder_info, sizeof(finder_info), NULL),
        "setxattr_finder_info");

    require_ok(magrathea_vfs_rename(
        client, &del,
        "/MacBookPro.sparsebundle/Info.plist.tmp",
        "/MacBookPro.sparsebundle/Info.plist",
        NULL),
        "atomic_rename_info_plist");

    require_ok(magrathea_vfs_pwrite(
        client, &del, "/MacBookPro.sparsebundle/Info.bckup",
        (const uint8_t *)info_plist, strlen(info_plist), NULL),
        "write_info_bckup");

    const char *token_bytes = "TM-SPARSEBUNDLE-TOKEN-V1";
    require_ok(magrathea_vfs_pwrite(
        client, &del, "/MacBookPro.sparsebundle/token",
        (const uint8_t *)token_bytes, strlen(token_bytes), NULL),
        "write_token");

    const char *machine_plist =
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
        "<plist version=\"1.0\"><dict>\n"
        "  <key>com.apple.backupd.HostUUID</key><string>9A77C0DE-1111-4222-8333-444455556666</string>\n"
        "  <key>com.apple.backupd.ModelID</key><string>Mac15,6</string>\n"
        "</dict></plist>\n";
    require_ok(magrathea_vfs_pwrite(
        client, &del, "/MacBookPro.sparsebundle/.dat.nosync0001",
        (const uint8_t *)machine_plist, strlen(machine_plist), NULL),
        "write_machine_id_nosync");
    require_ok(magrathea_vfs_rename(
        client, &del,
        "/MacBookPro.sparsebundle/.dat.nosync0001",
        "/MacBookPro.sparsebundle/com.apple.TimeMachine.MachineID.plist",
        NULL),
        "rename_machine_id_plist");

    /* Write four 8 MiB bands (bands/0 .. bands/3 = 32 MiB) via S3 Multipart Upload */
    uint8_t *band_buf = (uint8_t *)malloc(BAND_BYTES);
    if (!band_buf) {
        return 2;
    }
    for (uint32_t b = 0; b < 4; ++b) {
        char band_path[128];
        snprintf(band_path, sizeof(band_path), "/MacBookPro.sparsebundle/bands/%x", b);
        fill_band_pattern(band_buf, BAND_BYTES, b, 1U);
        upload_8mib_band_multipart(client, &del, band_path, band_buf);
    }

    /* ── PASS 2: Incremental Backup — listdir, xattr read, O(1) pread & sub-range band/1 patch ── */
    char dir_listing[4096];
    size_t dir_len = sizeof(dir_listing);
    char next_tok[128] = {0};
    require_ok(magrathea_vfs_listdir(
        client, &del, "/MacBookPro.sparsebundle/bands", 100, "",
        dir_listing, &dir_len, next_tok, sizeof(next_tok)),
        "listdir_bands");
    if (!strstr(dir_listing, "F|0|8388608|") || !strstr(dir_listing, "F|3|8388608|")) {
        fprintf(stderr, "Unexpected bands listing:\n%s\n", dir_listing);
        return 2;
    }

    /* Verify Apple FinderInfo xattr survived atomic rename */
    uint8_t read_xattr[64];
    size_t xattr_len = sizeof(read_xattr);
    require_ok(magrathea_vfs_getxattr(
        client, &del, "/MacBookPro.sparsebundle/Info.plist",
        "com.apple.FinderInfo", read_xattr, &xattr_len),
        "getxattr_finder_info");
    if (xattr_len != 32 || memcmp(read_xattr, finder_info, 32) != 0) {
        fprintf(stderr, "FinderInfo xattr mismatch after atomic rename\n");
        return 2;
    }

    /* Verify O(1) pread at high offset (7.5 MiB) inside 8 MiB bands/0 */
    fill_band_pattern(band_buf, BAND_BYTES, 0U, 1U);
    uint8_t probe[65536];
    size_t probe_len = sizeof(probe);
    require_ok(magrathea_vfs_pread(
        client, &del, "/MacBookPro.sparsebundle/bands/0", 7864320LL, probe, &probe_len),
        "pread_band0_high_offset");
    if (probe_len != sizeof(probe) || memcmp(probe, band_buf + 7864320U, sizeof(probe)) != 0) {
        fprintf(stderr, "O(1) pread mismatch on bands/0\n");
        return 2;
    }

    /* Sub-range 512 KiB delta modification on existing 8 MiB bands/1 using S3 UploadPartCopy! */
    uint8_t *delta_buf = (uint8_t *)malloc(DELTA_BYTES);
    if (!delta_buf) {
        return 2;
    }
    fill_band_pattern(delta_buf, DELTA_BYTES, 1U, 2U);

    char patch_upload_id[128] = {0};
    char p1_etag[128] = {0}, p2_etag[128] = {0}, p3_etag[128] = {0}, patched_etag[128] = {0};
    require_ok(magrathea_vfs_multipart_init(
        client, &del, "/MacBookPro.sparsebundle/bands/1", "PLAIN", NULL,
        patch_upload_id, sizeof(patch_upload_id)),
        "patch_band1_init");
    require_ok(magrathea_vfs_multipart_copy_part_range(
        client, &del, "/MacBookPro.sparsebundle/bands/1", patch_upload_id, 1,
        "/MacBookPro.sparsebundle/bands/1", 0LL, (int64_t)DELTA_OFFSET - 1LL,
        p1_etag, sizeof(p1_etag)),
        "patch_band1_copy_prefix");
    require_ok(magrathea_vfs_multipart_upload_part(
        client, &del, "/MacBookPro.sparsebundle/bands/1", patch_upload_id, 2,
        delta_buf, DELTA_BYTES, p2_etag, sizeof(p2_etag)),
        "patch_band1_upload_delta");
    require_ok(magrathea_vfs_multipart_copy_part_range(
        client, &del, "/MacBookPro.sparsebundle/bands/1", patch_upload_id, 3,
        "/MacBookPro.sparsebundle/bands/1",
        (int64_t)(DELTA_OFFSET + DELTA_BYTES), (int64_t)BAND_BYTES - 1LL,
        p3_etag, sizeof(p3_etag)),
        "patch_band1_copy_suffix");

    char patch_csv[512];
    snprintf(patch_csv, sizeof(patch_csv), "1:%s,2:%s,3:%s", p1_etag, p2_etag, p3_etag);
    require_ok(magrathea_vfs_multipart_complete(
        client, &del, "/MacBookPro.sparsebundle/bands/1", patch_upload_id, patch_csv, NULL,
        patched_etag, sizeof(patched_etag)),
        "patch_band1_complete");

    /* Verify cross-boundary O(1) pread spanning [prefix | 512 KiB delta | suffix] in bands/1 */
    fill_band_pattern(band_buf, BAND_BYTES, 1U, 1U);
    memcpy(band_buf + DELTA_OFFSET, delta_buf, DELTA_BYTES);

    size_t verify_span_len = 600U * 1024U;
    uint8_t *verify_span = (uint8_t *)malloc(verify_span_len);
    if (!verify_span) {
        return 2;
    }
    int64_t span_offset = (int64_t)DELTA_OFFSET - 32768LL;
    require_ok(magrathea_vfs_pread(
        client, &del, "/MacBookPro.sparsebundle/bands/1", span_offset, verify_span, &verify_span_len),
        "pread_patched_band1_cross_boundary");
    if (verify_span_len != 600U * 1024U
        || memcmp(verify_span, band_buf + span_offset, verify_span_len) != 0) {
        fprintf(stderr, "Cross-boundary verification failed on patched bands/1\n");
        return 2;
    }
    free(verify_span);
    free(delta_buf);

    /* Append new incremental 8 MiB band bands/4 and update SnapshotHistory.plist */
    fill_band_pattern(band_buf, BAND_BYTES, 4U, 2U);
    upload_8mib_band_multipart(client, &del, "/MacBookPro.sparsebundle/bands/4", band_buf);

    const char *snap_plist =
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
        "<plist version=\"1.0\"><dict>\n"
        "  <key>Snapshots</key><array>\n"
        "    <string>2026-12-27-110000.backup</string>\n"
        "    <string>2026-12-27-120000.backup</string>\n"
        "  </array>\n"
        "</dict></plist>\n";
    require_ok(magrathea_vfs_pwrite(
        client, &del, "/MacBookPro.sparsebundle/.dat.nosync0002",
        (const uint8_t *)snap_plist, strlen(snap_plist), NULL),
        "write_snapshot_history_nosync");
    require_ok(magrathea_vfs_rename(
        client, &del,
        "/MacBookPro.sparsebundle/.dat.nosync0002",
        "/MacBookPro.sparsebundle/com.apple.TimeMachine.SnapshotHistory.plist",
        NULL),
        "rename_snapshot_history_plist");

    /* ── PASS 3: Snapshot Compaction (prune bands/2) & Release Time Machine lock ── */
    require_ok(magrathea_vfs_unlink(
        client, &del, "/MacBookPro.sparsebundle/bands/2", NULL),
        "compact_prune_band2");
    magrathea_vfs_stat_t pruned_stat;
    require_ok(magrathea_vfs_stat(
        client, &del, "/MacBookPro.sparsebundle/bands/2", &pruned_stat),
        "stat_pruned_band2");
    if (pruned_stat.exists) {
        fprintf(stderr, "Pruned bands/2 still exists after compaction\n");
        return 2;
    }

    require_ok(magrathea_vfs_unlink(
        client, &del, "/MacBookPro.sparsebundle/lock", NULL),
        "release_bundle_lock");

    free(band_buf);
    magrathea_vfs_client_destroy(client);
    printf("TIMEMACHINE_SPARSEBUNDLE_BACKUP_OK bucket=%s bands_active=0,1,3,4 band1_etag=%s\n",
           bucket, patched_etag);
    return 0;
}
