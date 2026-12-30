package com.example.magrathea.tablestore.domain;

/**
 * Domain exceptions for the {@code table-store} Bounded Context, mapped cleanly by inbound REST
 * adapters to AWS S3 Tables and Apache Iceberg REST Catalog v1 HTTP status codes.
 */
public final class TableDomainExceptions {

    private TableDomainExceptions() {}

    public static class TableStoreException extends RuntimeException {
        public TableStoreException(String message) {
            super(message);
        }
    }

    public static final class TableBucketNotFoundException extends TableStoreException {
        public TableBucketNotFoundException(String bucket) {
            super("Table bucket does not exist: " + bucket);
        }
    }

    public static final class TableBucketAlreadyExistsException extends TableStoreException {
        public TableBucketAlreadyExistsException(String bucket) {
            super("Table bucket already exists: " + bucket);
        }
    }

    public static final class TableBucketNotEmptyException extends TableStoreException {
        public TableBucketNotEmptyException(String bucket) {
            super("Table bucket is not empty: " + bucket);
        }
    }

    public static final class TableNamespaceNotFoundException extends TableStoreException {
        public TableNamespaceNotFoundException(String bucket, String namespace) {
            super("Namespace '" + namespace + "' does not exist in table bucket '" + bucket + "'");
        }
    }

    public static final class TableNamespaceAlreadyExistsException extends TableStoreException {
        public TableNamespaceAlreadyExistsException(String bucket, String namespace) {
            super("Namespace '" + namespace + "' already exists in table bucket '" + bucket + "'");
        }
    }

    public static final class TableNamespaceNotEmptyException extends TableStoreException {
        public TableNamespaceNotEmptyException(String bucket, String namespace) {
            super("Namespace '" + namespace + "' is not empty in table bucket '" + bucket + "'");
        }
    }

    public static final class TableNotFoundException extends TableStoreException {
        public TableNotFoundException(String bucket, String namespace, String table) {
            super("Table '" + namespace + "." + table + "' does not exist in table bucket '" + bucket + "'");
        }
    }

    public static final class TableAlreadyExistsException extends TableStoreException {
        public TableAlreadyExistsException(String bucket, String namespace, String table) {
            super("Table '" + namespace + "." + table + "' already exists in table bucket '" + bucket + "'");
        }
    }

    public static final class TableCommitConflictException extends TableStoreException {
        public TableCommitConflictException(String message) {
            super(message);
        }
    }
}
