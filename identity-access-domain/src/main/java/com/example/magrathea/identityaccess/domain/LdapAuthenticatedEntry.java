package com.example.magrathea.identityaccess.domain;

import java.util.List;

/**
 * Verified LDAP / Active Directory principal entry returned after directory bind and group lookup.
 */
public record LdapAuthenticatedEntry(
        String distinguishedName,
        String uid,
        String displayName,
        List<String> groups) {

    public LdapAuthenticatedEntry {
        if (distinguishedName == null || distinguishedName.isBlank()) {
            throw new IllegalArgumentException("distinguishedName is required");
        }
        if (uid == null || uid.isBlank()) {
            throw new IllegalArgumentException("uid is required");
        }
        displayName = (displayName == null || displayName.isBlank()) ? uid : displayName.trim();
        groups = groups == null ? List.of() : List.copyOf(groups);
    }
}
