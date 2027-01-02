package com.example.magrathea.s3api.security;

import com.example.magrathea.s3api.adapter.web.S3AclSupport;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory AWS IAM / STS / SNS identity, policy, OIDC provider, and topic store
 * supporting Ceph s3-tests AWS Query-protocol conformance (Wave F).
 */
public final class S3AwsQueryIdentityStore {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final SecureRandom RNG = new SecureRandom();
    private static final String ALPHA_NUM = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    private static final String SECRET_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

    public static final Map<String, String> MANAGED_POLICIES = Map.of(
        "arn:aws:iam::aws:policy/AmazonS3FullAccess",
        "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"s3:*\",\"Resource\":\"*\"}]}",
        "arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess",
        "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"s3:Get*\",\"s3:List*\"],\"Resource\":\"*\"}]}",
        "arn:aws:iam::aws:policy/AmazonSNSFullAccess",
        "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"sns:*\",\"Resource\":\"*\"}]}",
        "arn:aws:iam::aws:policy/AmazonSNSReadOnlyAccess",
        "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"sns:GetTopicAttributes\",\"sns:List*\"],\"Resource\":\"*\"}]}",
        "arn:aws:iam::aws:policy/IAMFullAccess",
        "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"iam:*\",\"Resource\":\"*\"}]}",
        "arn:aws:iam::aws:policy/IAMReadOnlyAccess",
        "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"iam:Get*\",\"iam:List*\"],\"Resource\":\"*\"}]}"
    );

    public static final class IamUser {
        public final String accountId;
        public final String userId;
        public final boolean dynamicIamUser;
        public final Instant createDate;
        public String userName;
        public String path;
        public final Map<String, String> inlinePolicies = new LinkedHashMap<>();
        public final Set<String> attachedManagedPolicies = new LinkedHashSet<>();
        public final Set<String> groupKeys = new LinkedHashSet<>();
        public final List<AccessKeyEntry> accessKeys = new ArrayList<>();

        public IamUser(String accountId, String userId, String userName, String path, boolean dynamicIamUser) {
            this.accountId = accountId == null ? "" : accountId;
            this.userId = userId;
            this.userName = userName;
            this.path = normalizePath(path);
            this.dynamicIamUser = dynamicIamUser;
            this.createDate = Instant.now();
        }

        public String arn() {
            return "arn:aws:iam::" + accountId + ":user" + path + userName;
        }
    }

    public static final class AccessKeyEntry {
        public final String accessKeyId;
        public final String secretAccessKey;
        public final String ownerUserId;
        public final String accountId;
        public final boolean rootKey;
        public final Instant createDate;
        public String status;

        public AccessKeyEntry(String accessKeyId, String secretAccessKey, String ownerUserId,
                              String accountId, boolean rootKey) {
            this.accessKeyId = accessKeyId;
            this.secretAccessKey = secretAccessKey;
            this.ownerUserId = ownerUserId;
            this.accountId = accountId == null ? "" : accountId;
            this.rootKey = rootKey;
            this.createDate = Instant.now();
            this.status = "Active";
        }
    }

    public static final class IamGroup {
        public final String accountId;
        public final String groupId;
        public final Instant createDate;
        public String groupName;
        public String path;
        public final Map<String, String> inlinePolicies = new LinkedHashMap<>();
        public final Set<String> attachedManagedPolicies = new LinkedHashSet<>();
        public final Set<String> memberUserIds = new LinkedHashSet<>();

        public IamGroup(String accountId, String groupId, String groupName, String path) {
            this.accountId = accountId == null ? "" : accountId;
            this.groupId = groupId;
            this.groupName = groupName;
            this.path = normalizePath(path);
            this.createDate = Instant.now();
        }

        public String arn() {
            return "arn:aws:iam::" + accountId + ":group" + path + groupName;
        }
    }

    public static final class IamRole {
        public final String accountId;
        public final String roleId;
        public final Instant createDate;
        public String roleName;
        public String path;
        public String assumeRolePolicyDocument;
        public String description;
        public int maxSessionDuration;
        public final Map<String, List<String>> tags = new LinkedHashMap<>();
        public final Map<String, String> inlinePolicies = new LinkedHashMap<>();
        public final Set<String> attachedManagedPolicies = new LinkedHashSet<>();

        public IamRole(String accountId, String roleId, String roleName, String path,
                       String assumeRolePolicyDocument, String description, int maxSessionDuration) {
            this.accountId = accountId == null ? "" : accountId;
            this.roleId = roleId;
            this.roleName = roleName;
            this.path = normalizePath(path);
            this.assumeRolePolicyDocument = assumeRolePolicyDocument;
            this.description = description == null ? "" : description;
            this.maxSessionDuration = maxSessionDuration > 0 ? maxSessionDuration : 3600;
            this.createDate = Instant.now();
        }

        public String arn() {
            return "arn:aws:iam::" + accountId + ":role" + path + roleName;
        }
    }

    public static final class OidcProvider {
        public final String accountId;
        public final String arn;
        public final String url;
        public final String urlHostPath;
        public final Instant createDate;
        public final List<String> clientIds = new ArrayList<>();
        public final List<String> thumbprints = new ArrayList<>();

        public OidcProvider(String accountId, String url, String urlHostPath,
                            List<String> clientIds, List<String> thumbprints) {
            this.accountId = accountId == null ? "" : accountId;
            this.url = url;
            this.urlHostPath = urlHostPath;
            this.arn = "arn:aws:iam::" + this.accountId + ":oidc-provider/" + urlHostPath;
            this.createDate = Instant.now();
            if (clientIds != null) {
                for (String c : clientIds) {
                    if (c != null && !c.isBlank() && !this.clientIds.contains(c)) {
                        this.clientIds.add(c);
                    }
                }
            }
            if (thumbprints != null) {
                for (String t : thumbprints) {
                    if (t != null && !t.isBlank()) {
                        this.thumbprints.add(t);
                    }
                }
            }
        }
    }

    public record StsSessionMeta(
        String accessKeyId,
        String callerPrincipal,
        String accountId,
        boolean assumedRole,
        String roleAccountId,
        String roleName,
        String roleArn,
        String sessionArn,
        String sessionPolicyJson,
        Map<String, List<String>> principalTags
    ) {}

    public static final class SnsTopic {
        public final String accountId;
        public final String name;
        public final String topicArn;
        public final Map<String, String> attributes = new LinkedHashMap<>();

        public SnsTopic(String accountId, String name) {
            this.accountId = accountId == null ? "" : accountId;
            this.name = name;
            this.topicArn = "arn:aws:sns:us-east-1:" + this.accountId + ":" + name;
            this.attributes.put("TopicArn", this.topicArn);
            this.attributes.put("Owner", this.accountId);
            this.attributes.put("Policy", "");
        }
    }

    private static volatile S3AwsQueryIdentityStore CURRENT;

    private final S3CredentialStore credentialStore;
    private final Map<String, IamUser> usersByAcctAndLowerName = new ConcurrentHashMap<>();
    private final Map<String, IamUser> usersById = new ConcurrentHashMap<>();
    private final Map<String, IamUser> usersByStaticPrincipal = new ConcurrentHashMap<>();
    private final Map<String, List<AccessKeyEntry>> rootAccessKeysByAccount = new ConcurrentHashMap<>();
    private final Map<String, IamGroup> groupsByAcctAndLowerName = new ConcurrentHashMap<>();
    private final Map<String, IamRole> rolesByAcctAndLowerName = new ConcurrentHashMap<>();
    private final Map<String, IamRole> rolesByArn = new ConcurrentHashMap<>();
    private final Map<String, OidcProvider> oidcByArn = new ConcurrentHashMap<>();
    private final Map<String, StsSessionMeta> stsSessionsByAccessKey = new ConcurrentHashMap<>();
    private final Map<String, SnsTopic> snsTopicsByArn = new ConcurrentHashMap<>();
    private final Map<String, String> accountIdByPrincipal = new ConcurrentHashMap<>();

    public S3AwsQueryIdentityStore(S3CredentialStore credentialStore, S3SecurityProperties properties) {
        this.credentialStore = credentialStore;
        bootstrapStaticUsers(properties);
        S3AclSupport.setDynamicIdentityResolvers(this::resolveCanonicalIdentityById, this::resolveAccountIdForPrincipal);
        CURRENT = this;
    }

    public static S3AwsQueryIdentityStore current() {
        return CURRENT;
    }

    private void bootstrapStaticUsers(S3SecurityProperties properties) {
        registerStaticUser("", "testid", "main");
        registerStaticUser("", S3AclSupport.ALT_IDENTITY.id(), "alt");
        registerStaticUser("", S3AclSupport.IAM_IDENTITY.id(), "iam");
        registerStaticUser("testx", S3AclSupport.TENANT_IDENTITY.id(), "tenant");
        accountIdByPrincipal.put("iamroot", "RGW11111111111111111");
        accountIdByPrincipal.put("RGW11111111111111111", "RGW11111111111111111");
        accountIdByPrincipal.put("iamaltroot", "RGW22222222222222222");
        accountIdByPrincipal.put("RGW22222222222222222", "RGW22222222222222222");
        if (properties != null && properties.getCredentials() != null) {
            for (var cred : properties.getCredentials()) {
                String p = cred.getPrincipal();
                String arn = cred.getPrincipalArn();
                String acct = extractAccountFromArn(arn);
                if (p != null && acct != null && !acct.isBlank()) {
                    accountIdByPrincipal.put(p, acct);
                    accountIdByPrincipal.put(acct, acct);
                }
            }
        }
    }

    private void registerStaticUser(String accountId, String userName, String staticPrincipal) {
        IamUser u = new IamUser(accountId, userName, userName, "/", false);
        usersByAcctAndLowerName.put(scopedKey(accountId, userName), u);
        usersById.put(userName, u);
        usersByStaticPrincipal.put(staticPrincipal, u);
        if (accountId != null && !accountId.isBlank()) {
            accountIdByPrincipal.put(staticPrincipal, accountId);
            accountIdByPrincipal.put(userName, accountId);
        }
    }

    public Optional<S3AclSupport.CanonicalIdentity> resolveCanonicalIdentityById(String id) {
        if (id == null || id.isBlank()) {
            return Optional.empty();
        }
        IamUser u = usersById.get(id);
        if (u != null) {
            return Optional.of(new S3AclSupport.CanonicalIdentity(u.userId, u.userName, null));
        }
        return Optional.empty();
    }

    public String resolveAccountIdForPrincipal(String principal) {
        if (principal == null || principal.isBlank()) {
            return null;
        }
        String direct = accountIdByPrincipal.get(principal);
        if (direct != null) {
            return direct;
        }
        IamUser u = usersById.get(principal);
        if (u != null && !u.accountId.isBlank()) {
            return u.accountId;
        }
        if (principal.startsWith("RGW") || principal.matches("\\d{12}")) {
            return principal;
        }
        return null;
    }

    public static String scopedKey(String accountId, String name) {
        return (accountId == null ? "" : accountId) + "\u0000" + name.toLowerCase(Locale.ROOT);
    }

    public static String normalizePath(String path) {
        if (path == null || path.isBlank()) {
            return "/";
        }
        String p = path.trim();
        if (!p.startsWith("/")) {
            p = "/" + p;
        }
        if (!p.endsWith("/")) {
            p = p + "/";
        }
        return p;
    }

    public static String extractAccountFromArn(String arn) {
        if (arn == null || !arn.startsWith("arn:")) {
            return "";
        }
        String[] parts = arn.split(":", 6);
        return parts.length >= 5 ? parts[4] : "";
    }

    public static String randomId(String prefix) {
        StringBuilder sb = new StringBuilder(prefix.length() + 16);
        sb.append(prefix);
        for (int i = 0; i < 16; i++) {
            sb.append(ALPHA_NUM.charAt(RNG.nextInt(ALPHA_NUM.length())));
        }
        return sb.toString();
    }

    public static String randomSecret() {
        StringBuilder sb = new StringBuilder(40);
        for (int i = 0; i < 40; i++) {
            sb.append(SECRET_CHARS.charAt(RNG.nextInt(SECRET_CHARS.length())));
        }
        return sb.toString();
    }

    // ─── Users ───

    public synchronized IamUser findUser(String accountId, String userName) {
        if (userName == null || userName.isBlank()) {
            return null;
        }
        return usersByAcctAndLowerName.get(scopedKey(accountId, userName));
    }

    public synchronized IamUser findUserById(String userId) {
        return userId == null ? null : usersById.get(userId);
    }

    public synchronized IamUser findUserForCaller(String principal, String principalArn, String accountId) {
        if (principal != null) {
            IamUser byStatic = usersByStaticPrincipal.get(principal);
            if (byStatic != null) return byStatic;
            IamUser byId = usersById.get(principal);
            if (byId != null) return byId;
        }
        if (principalArn != null && principalArn.contains(":user/")) {
            String after = principalArn.substring(principalArn.indexOf(":user/") + 6);
            int slash = after.lastIndexOf('/');
            String uName = slash >= 0 ? after.substring(slash + 1) : after;
            return findUser(accountId, uName);
        }
        return null;
    }

    public synchronized IamUser createUser(String accountId, String userName, String path) {
        String key = scopedKey(accountId, userName);
        if (usersByAcctAndLowerName.containsKey(key)) {
            return null;
        }
        String uid = randomId("AIDA");
        IamUser u = new IamUser(accountId, uid, userName, path, true);
        usersByAcctAndLowerName.put(key, u);
        usersById.put(uid, u);
        if (accountId != null && !accountId.isBlank()) {
            accountIdByPrincipal.put(uid, accountId);
        }
        return u;
    }

    public synchronized boolean updateUser(String accountId, String userName, String newUserName, String newPath) {
        String oldKey = scopedKey(accountId, userName);
        IamUser u = usersByAcctAndLowerName.get(oldKey);
        if (u == null) return false;
        String targetName = (newUserName != null && !newUserName.isBlank()) ? newUserName : u.userName;
        String newKey = scopedKey(accountId, targetName);
        if (!oldKey.equals(newKey) && usersByAcctAndLowerName.containsKey(newKey)) {
            throw new IllegalStateException("EntityAlreadyExists");
        }
        if (newPath != null && !newPath.isBlank()) {
            u.path = normalizePath(newPath);
        }
        if (!oldKey.equals(newKey)) {
            usersByAcctAndLowerName.remove(oldKey);
            u.userName = targetName;
            usersByAcctAndLowerName.put(newKey, u);
        }
        for (AccessKeyEntry ak : u.accessKeys) {
            if (credentialStore != null) {
                credentialStore.upsertRuntimeIamCredential(
                    ak.accessKeyId, ak.secretAccessKey, u.userId, u.arn(), u.accountId, "Active".equals(ak.status));
            }
        }
        return true;
    }

    public synchronized String deleteUser(String accountId, String userName) {
        String key = scopedKey(accountId, userName);
        IamUser u = usersByAcctAndLowerName.get(key);
        if (u == null) return "NoSuchEntity";
        if (!u.attachedManagedPolicies.isEmpty() || !u.inlinePolicies.isEmpty()
                || !u.accessKeys.isEmpty()) {
            return "DeleteConflict";
        }
        for (String gk : u.groupKeys) {
            IamGroup g = groupsByAcctAndLowerName.get(gk);
            if (g != null) {
                g.memberUserIds.remove(u.userId);
            }
        }
        u.groupKeys.clear();
        usersByAcctAndLowerName.remove(key);
        usersById.remove(u.userId);
        accountIdByPrincipal.remove(u.userId);
        return null;
    }

    public synchronized List<IamUser> listUsers(String accountId, String pathPrefix) {
        String acct = accountId == null ? "" : accountId;
        String pfx = (pathPrefix == null || pathPrefix.isBlank()) ? "/" : pathPrefix;
        List<IamUser> out = new ArrayList<>();
        for (IamUser u : usersByAcctAndLowerName.values()) {
            if (!u.dynamicIamUser) continue;
            if (!acct.equals(u.accountId)) continue;
            if (u.path.startsWith(pfx)) {
                out.add(u);
            }
        }
        out.sort(Comparator.comparing(u -> u.userName.toLowerCase(Locale.ROOT)));
        return out;
    }

    // ─── Access Keys ───

    public synchronized AccessKeyEntry createAccessKey(String accountId, String userName,
                                                       String callerPrincipal, String callerArn) {
        if (userName == null || userName.isBlank()) {
            String ak = randomId("AKIA");
            String sk = randomSecret();
            AccessKeyEntry entry = new AccessKeyEntry(ak, sk, callerPrincipal, accountId, true);
            rootAccessKeysByAccount.computeIfAbsent(accountId == null ? "" : accountId, k -> new ArrayList<>()).add(entry);
            if (credentialStore != null) {
                credentialStore.upsertRuntimeIamCredential(ak, sk, callerPrincipal, callerArn, accountId, true);
            }
            return entry;
        }
        IamUser u = findUser(accountId, userName);
        if (u == null) return null;
        String ak = randomId("AKIA");
        String sk = randomSecret();
        AccessKeyEntry entry = new AccessKeyEntry(ak, sk, u.userId, u.accountId, false);
        u.accessKeys.add(entry);
        if (credentialStore != null) {
            credentialStore.upsertRuntimeIamCredential(ak, sk, u.userId, u.arn(), u.accountId, true);
        }
        return entry;
    }

    public synchronized boolean updateAccessKey(String accountId, String userName, String accessKeyId, String status) {
        List<AccessKeyEntry> list = resolveAccessKeyList(accountId, userName);
        if (list == null) return false;
        for (AccessKeyEntry e : list) {
            if (e.accessKeyId.equals(accessKeyId)) {
                e.status = status;
                if (credentialStore != null) {
                    credentialStore.setRuntimeIamCredentialActive(accessKeyId, "Active".equals(status));
                }
                return true;
            }
        }
        return false;
    }

    public synchronized boolean deleteAccessKey(String accountId, String userName, String accessKeyId) {
        List<AccessKeyEntry> list = resolveAccessKeyList(accountId, userName);
        if (list == null) return false;
        boolean removed = list.removeIf(e -> e.accessKeyId.equals(accessKeyId));
        if (removed && credentialStore != null) {
            credentialStore.deleteRuntimeIamCredential(accessKeyId);
        }
        return removed;
    }

    public synchronized List<AccessKeyEntry> listAccessKeys(String accountId, String userName) {
        List<AccessKeyEntry> list = resolveAccessKeyList(accountId, userName);
        return list == null ? null : List.copyOf(list);
    }

    private List<AccessKeyEntry> resolveAccessKeyList(String accountId, String userName) {
        if (userName == null || userName.isBlank()) {
            return rootAccessKeysByAccount.computeIfAbsent(accountId == null ? "" : accountId, k -> new ArrayList<>());
        }
        IamUser u = findUser(accountId, userName);
        return u == null ? null : u.accessKeys;
    }

    // ─── Groups ───

    public synchronized IamGroup createGroup(String accountId, String groupName, String path) {
        String key = scopedKey(accountId, groupName);
        if (groupsByAcctAndLowerName.containsKey(key)) return null;
        IamGroup g = new IamGroup(accountId, randomId("AGPA"), groupName, path);
        groupsByAcctAndLowerName.put(key, g);
        return g;
    }

    public synchronized IamGroup findGroup(String accountId, String groupName) {
        if (groupName == null || groupName.isBlank()) return null;
        return groupsByAcctAndLowerName.get(scopedKey(accountId, groupName));
    }

    public synchronized boolean updateGroup(String accountId, String groupName, String newGroupName, String newPath) {
        String oldKey = scopedKey(accountId, groupName);
        IamGroup g = groupsByAcctAndLowerName.get(oldKey);
        if (g == null) return false;
        String targetName = (newGroupName != null && !newGroupName.isBlank()) ? newGroupName : g.groupName;
        String newKey = scopedKey(accountId, targetName);
        if (!oldKey.equals(newKey) && groupsByAcctAndLowerName.containsKey(newKey)) {
            throw new IllegalStateException("EntityAlreadyExists");
        }
        if (newPath != null && !newPath.isBlank()) {
            g.path = normalizePath(newPath);
        }
        if (!oldKey.equals(newKey)) {
            groupsByAcctAndLowerName.remove(oldKey);
            g.groupName = targetName;
            groupsByAcctAndLowerName.put(newKey, g);
            for (String uid : g.memberUserIds) {
                IamUser u = usersById.get(uid);
                if (u != null) {
                    u.groupKeys.remove(oldKey);
                    u.groupKeys.add(newKey);
                }
            }
        }
        return true;
    }

    public synchronized String deleteGroup(String accountId, String groupName) {
        String key = scopedKey(accountId, groupName);
        IamGroup g = groupsByAcctAndLowerName.get(key);
        if (g == null) return "NoSuchEntity";
        if (!g.inlinePolicies.isEmpty() || !g.attachedManagedPolicies.isEmpty() || !g.memberUserIds.isEmpty()) {
            return "DeleteConflict";
        }
        groupsByAcctAndLowerName.remove(key);
        return null;
    }

    public synchronized List<IamGroup> listGroups(String accountId, String pathPrefix) {
        String acct = accountId == null ? "" : accountId;
        String pfx = (pathPrefix == null || pathPrefix.isBlank()) ? "/" : pathPrefix;
        List<IamGroup> out = new ArrayList<>();
        for (IamGroup g : groupsByAcctAndLowerName.values()) {
            if (!acct.equals(g.accountId)) continue;
            if (g.path.startsWith(pfx)) out.add(g);
        }
        out.sort(Comparator.comparing(g -> g.groupName.toLowerCase(Locale.ROOT)));
        return out;
    }

    public synchronized boolean addUserToGroup(String accountId, String groupName, String userName) {
        IamGroup g = findGroup(accountId, groupName);
        IamUser u = findUser(accountId, userName);
        if (g == null || u == null) return false;
        g.memberUserIds.add(u.userId);
        u.groupKeys.add(scopedKey(accountId, g.groupName));
        return true;
    }

    public synchronized boolean removeUserFromGroup(String accountId, String groupName, String userName) {
        IamGroup g = findGroup(accountId, groupName);
        IamUser u = findUser(accountId, userName);
        if (g == null || u == null) return false;
        g.memberUserIds.remove(u.userId);
        u.groupKeys.remove(scopedKey(accountId, g.groupName));
        return true;
    }

    public synchronized List<IamGroup> listGroupsForUser(String accountId, String userName) {
        IamUser u = findUser(accountId, userName);
        if (u == null) return null;
        List<IamGroup> out = new ArrayList<>();
        for (String gk : u.groupKeys) {
            IamGroup g = groupsByAcctAndLowerName.get(gk);
            if (g != null) out.add(g);
        }
        out.sort(Comparator.comparing(g -> g.groupName.toLowerCase(Locale.ROOT)));
        return out;
    }

    public synchronized List<IamUser> groupMembers(IamGroup g) {
        List<IamUser> out = new ArrayList<>();
        for (String uid : g.memberUserIds) {
            IamUser u = usersById.get(uid);
            if (u != null) out.add(u);
        }
        out.sort(Comparator.comparing(u -> u.userName.toLowerCase(Locale.ROOT)));
        return out;
    }

    // ─── Roles ───

    public synchronized IamRole createRole(String accountId, String roleName, String path,
                                           String assumeRolePolicyDocument, String description,
                                           int maxSessionDuration, Map<String, List<String>> tags) {
        String key = scopedKey(accountId, roleName);
        if (rolesByAcctAndLowerName.containsKey(key)) return null;
        IamRole r = new IamRole(accountId, randomId("AROA"), roleName, path,
            assumeRolePolicyDocument, description, maxSessionDuration);
        if (tags != null) {
            tags.forEach((k, v) -> r.tags.put(k, new ArrayList<>(v)));
        }
        rolesByAcctAndLowerName.put(key, r);
        rolesByArn.put(r.arn(), r);
        return r;
    }

    public synchronized IamRole findRole(String accountId, String roleName) {
        if (roleName == null || roleName.isBlank()) return null;
        return rolesByAcctAndLowerName.get(scopedKey(accountId, roleName));
    }

    public synchronized IamRole findRoleByArn(String roleArn) {
        if (roleArn == null || roleArn.isBlank()) return null;
        IamRole direct = rolesByArn.get(roleArn);
        if (direct != null) return direct;
        for (IamRole r : rolesByAcctAndLowerName.values()) {
            if (r.arn().equalsIgnoreCase(roleArn)) return r;
        }
        return null;
    }

    public boolean hasRoleArn(String roleArn) {
        return findRoleByArn(roleArn) != null;
    }

    public synchronized String deleteRole(String accountId, String roleName) {
        String key = scopedKey(accountId, roleName);
        IamRole r = rolesByAcctAndLowerName.get(key);
        if (r == null) return "NoSuchEntity";
        if (!r.inlinePolicies.isEmpty() || !r.attachedManagedPolicies.isEmpty()) {
            return "DeleteConflict";
        }
        rolesByAcctAndLowerName.remove(key);
        rolesByArn.remove(r.arn());
        return null;
    }

    public synchronized List<IamRole> listRoles(String accountId, String pathPrefix) {
        String acct = accountId == null ? "" : accountId;
        String pfx = (pathPrefix == null || pathPrefix.isBlank()) ? "/" : pathPrefix;
        List<IamRole> out = new ArrayList<>();
        for (IamRole r : rolesByAcctAndLowerName.values()) {
            if (!acct.equals(r.accountId)) continue;
            if (r.path.startsWith(pfx)) out.add(r);
        }
        out.sort(Comparator.comparing(r -> r.roleName.toLowerCase(Locale.ROOT)));
        return out;
    }

    // ─── OIDC Providers ───

    public static String stripUrlScheme(String url) {
        if (url == null) return "";
        String u = url.trim();
        if (u.startsWith("https://")) u = u.substring(8);
        else if (u.startsWith("http://")) u = u.substring(7);
        while (u.endsWith("/")) u = u.substring(0, u.length() - 1);
        return u;
    }

    public synchronized OidcProvider createOidcProvider(String accountId, String url,
                                                        List<String> clientIds, List<String> thumbprints) {
        String hostPath = stripUrlScheme(url);
        String arn = "arn:aws:iam::" + (accountId == null ? "" : accountId) + ":oidc-provider/" + hostPath;
        if (oidcByArn.containsKey(arn)) return null;
        OidcProvider p = new OidcProvider(accountId, url, hostPath, clientIds, thumbprints);
        oidcByArn.put(p.arn, p);
        return p;
    }

    public synchronized OidcProvider findOidcProviderByArn(String arn) {
        return arn == null ? null : oidcByArn.get(arn);
    }

    public synchronized OidcProvider findOidcProviderForIssuer(String accountId, String issuerHostPath) {
        String acct = accountId == null ? "" : accountId;
        String exactArn = "arn:aws:iam::" + acct + ":oidc-provider/" + issuerHostPath;
        OidcProvider direct = oidcByArn.get(exactArn);
        if (direct != null) return direct;
        return null;
    }

    public synchronized boolean deleteOidcProvider(String arn) {
        return oidcByArn.remove(arn) != null;
    }

    public synchronized List<OidcProvider> listOidcProviders(String accountId) {
        String acct = accountId == null ? "" : accountId;
        List<OidcProvider> out = new ArrayList<>();
        for (OidcProvider p : oidcByArn.values()) {
            if (acct.equals(p.accountId)) out.add(p);
        }
        return out;
    }

    // ─── STS Sessions ───

    public void registerStsSession(StsSessionMeta meta, String secretKey, String sessionToken, Instant expiresAt) {
        stsSessionsByAccessKey.put(meta.accessKeyId(), meta);
        if (meta.accountId() != null && !meta.accountId().isBlank()) {
            accountIdByPrincipal.put(meta.callerPrincipal(), meta.accountId());
        }
        if (credentialStore != null) {
            credentialStore.registerTemporaryStsCredential(
                meta.accessKeyId(),
                secretKey,
                sessionToken,
                meta.callerPrincipal(),
                meta.sessionArn() != null ? meta.sessionArn() : meta.callerPrincipal(),
                meta.accountId(),
                expiresAt);
        }
    }

    public StsSessionMeta findStsSession(String accessKeyId) {
        return accessKeyId == null ? null : stsSessionsByAccessKey.get(accessKeyId);
    }

    public StsSessionMeta findStsSessionByPrincipalOrArn(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String v = value.trim();
        for (StsSessionMeta s : stsSessionsByAccessKey.values()) {
            if (v.equals(s.accessKeyId())
                    || v.equals(s.sessionArn())
                    || v.equals(s.roleArn())
                    || v.equals(s.callerPrincipal())) {
                return s;
            }
            if (s.sessionArn() != null && s.sessionArn().endsWith("/" + v)) {
                return s;
            }
        }
        return null;
    }

    // ─── SNS Topics ───

    public synchronized SnsTopic createOrGetTopic(String accountId, String name) {
        String arn = "arn:aws:sns:us-east-1:" + (accountId == null ? "" : accountId) + ":" + name;
        return snsTopicsByArn.computeIfAbsent(arn, k -> new SnsTopic(accountId, name));
    }

    public synchronized SnsTopic findTopic(String topicArn) {
        return topicArn == null ? null : snsTopicsByArn.get(topicArn);
    }

    public synchronized List<SnsTopic> listTopics(String accountId) {
        String acct = accountId == null ? "" : accountId;
        List<SnsTopic> out = new ArrayList<>();
        for (SnsTopic t : snsTopicsByArn.values()) {
            if (acct.equals(t.accountId)) out.add(t);
        }
        return out;
    }

    public synchronized void deleteTopic(String topicArn) {
        if (topicArn != null) {
            snsTopicsByArn.remove(topicArn);
        }
    }

    // ─── Effective Identity Policy Evaluation ───

    public boolean isDynamicIamUser(String principal, String principalArn, String accountId) {
        IamUser u = findUserForCaller(principal, principalArn, accountId);
        return u != null && u.dynamicIamUser;
    }

    public boolean isRootUser(String principalArn) {
        return principalArn != null && principalArn.endsWith(":root");
    }

    public synchronized List<String> identityPoliciesForCaller(
            String accessKey, String principal, String principalArn, String accountId) {
        StsSessionMeta sts = findStsSession(accessKey);
        if (sts != null && sts.assumedRole()) {
            IamRole role = findRole(sts.roleAccountId(), sts.roleName());
            if (role == null) return List.of();
            List<String> list = new ArrayList<>(role.inlinePolicies.values());
            for (String mArn : role.attachedManagedPolicies) {
                String doc = MANAGED_POLICIES.get(mArn);
                if (doc != null) list.add(doc);
            }
            return list;
        }
        IamUser u = findUserForCaller(principal, principalArn, accountId);
        if (u == null) return List.of();
        List<String> list = new ArrayList<>(u.inlinePolicies.values());
        for (String mArn : u.attachedManagedPolicies) {
            String doc = MANAGED_POLICIES.get(mArn);
            if (doc != null) list.add(doc);
        }
        for (String gk : u.groupKeys) {
            IamGroup g = groupsByAcctAndLowerName.get(gk);
            if (g != null) {
                list.addAll(g.inlinePolicies.values());
                for (String mArn : g.attachedManagedPolicies) {
                    String doc = MANAGED_POLICIES.get(mArn);
                    if (doc != null) list.add(doc);
                }
            }
        }
        return list;
    }

    public synchronized boolean hasAnyTagConditionPolicies() {
        for (IamUser u : usersByAcctAndLowerName.values()) {
            for (String p : u.inlinePolicies.values()) {
                if (p != null && (p.contains("Tag") || p.contains("tag"))) return true;
            }
        }
        for (IamRole r : rolesByAcctAndLowerName.values()) {
            for (String p : r.inlinePolicies.values()) {
                if (p != null && (p.contains("Tag") || p.contains("tag"))) return true;
            }
        }
        return false;
    }

    public synchronized int countUsers(String accountId) {
        return listUsers(accountId, "/").size();
    }

    public synchronized int countGroups(String accountId) {
        return listGroups(accountId, "/").size();
    }

    public synchronized int countRoles(String accountId) {
        return listRoles(accountId, "/").size();
    }

    /**
     * Validates an IAM identity policy document (Version, Statement, unique Sid, no Principal, max size).
     * Returns null if valid, or an error message if invalid.
     */
    public static String validateIdentityPolicyDocument(String policyName, String policyDoc) {
        if (policyName == null || policyName.isBlank() || policyName.length() > 128) {
            return "PolicyName exceeds maximum allowed length of 128 characters";
        }
        if (policyDoc == null || policyDoc.isBlank() || policyDoc.length() > 10_240) {
            return "PolicyDocument exceeds maximum allowed size";
        }
        try {
            JsonNode doc = JSON.readTree(policyDoc);
            if (doc == null || !doc.isObject()) {
                return "Policy document must be a JSON object";
            }
            if (doc.has("Version")) {
                String v = doc.get("Version").asString("");
                if (!"2012-10-17".equals(v) && !"2008-10-17".equals(v)) {
                    return "Invalid policy Version: " + v;
                }
            }
            JsonNode stmts = doc.get("Statement");
            if (stmts == null || (!stmts.isArray() && !stmts.isObject())
                    || (stmts.isArray() && stmts.isEmpty())) {
                return "Policy must contain at least one Statement";
            }
            List<JsonNode> list = new ArrayList<>();
            if (stmts.isObject()) list.add(stmts);
            else stmts.forEach(list::add);
            Set<String> sids = new LinkedHashSet<>();
            for (JsonNode s : list) {
                if (!s.isObject()) return "Statement must be a JSON object";
                if (s.has("Principal") || s.has("NotPrincipal")) {
                    return "Identity-based policies cannot contain Principal or NotPrincipal";
                }
                if (s.has("Sid")) {
                    String sid = s.get("Sid").asString("");
                    if (!sid.isBlank() && !sids.add(sid)) {
                        return "Duplicate Sid in policy document: " + sid;
                    }
                }
            }
            return null;
        } catch (Exception ex) {
            return "Malformed policy document: " + ex.getMessage();
        }
    }
}
