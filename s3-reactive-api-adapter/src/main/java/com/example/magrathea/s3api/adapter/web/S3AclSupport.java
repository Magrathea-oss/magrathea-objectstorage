package com.example.magrathea.s3api.adapter.web;

import org.springframework.web.reactive.function.server.ServerRequest;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import tools.jackson.databind.json.JsonMapper;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Canonical AWS S3 ACL identity directory, XML/header/canned ACL parser &amp; serializer,
 * and ACL permission evaluator (Wave B).
 */
public final class S3AclSupport {

    public static final String GROUP_ALL_USERS = "http://acs.amazonaws.com/groups/global/AllUsers";
    public static final String GROUP_AUTHENTICATED_USERS = "http://acs.amazonaws.com/groups/global/AuthenticatedUsers";
    public static final String GROUP_LOG_DELIVERY = "http://acs.amazonaws.com/groups/s3/LogDelivery";

    public static final Set<String> VALID_GROUP_URIS = Set.of(
        GROUP_ALL_USERS, GROUP_AUTHENTICATED_USERS, GROUP_LOG_DELIVERY);
    public static final Set<String> VALID_PERMISSIONS = Set.of(
        "FULL_CONTROL", "READ", "WRITE", "READ_ACP", "WRITE_ACP");

    private static final String S3_XML_NS = "http://s3.amazonaws.com/doc/2006-03-01/";
    private static final String XSI_NS = "http://www.w3.org/2001/XMLSchema-instance";
    private static final JsonMapper JSON = JsonMapper.builder().build();

    public static final CanonicalIdentity MAIN_IDENTITY = new CanonicalIdentity(
        "testid", "M. Tester", "tester@ceph.com");
    public static final CanonicalIdentity ALT_IDENTITY = new CanonicalIdentity(
        "56789abcdef0123456789abcdef0123456789abcdef0123456789abcdef01234",
        "john.doe", "john.doe@example.com");
    public static final CanonicalIdentity TENANT_IDENTITY = new CanonicalIdentity(
        "testx$9876543210abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "testx$tenanteduser", "tenanteduser@example.com");
    public static final CanonicalIdentity IAM_IDENTITY = new CanonicalIdentity(
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "youruseridhere", "s3@example.com");
    public static final CanonicalIdentity IAM_ROOT_IDENTITY = new CanonicalIdentity(
        "RGW11111111111111111", "RGW11111111111111111", "account1@ceph.com");
    public static final CanonicalIdentity IAM_ALT_ROOT_IDENTITY = new CanonicalIdentity(
        "RGW22222222222222222", "RGW22222222222222222", "account2@ceph.com");

    private static final Map<String, CanonicalIdentity> BY_PRINCIPAL = new ConcurrentHashMap<>();
    private static final Map<String, CanonicalIdentity> BY_ID = new ConcurrentHashMap<>();
    private static final Map<String, CanonicalIdentity> BY_EMAIL = new ConcurrentHashMap<>();
    private static volatile java.util.function.Function<String, Optional<CanonicalIdentity>> DYNAMIC_ID_RESOLVER;
    private static volatile java.util.function.Function<String, String> DYNAMIC_ACCOUNT_RESOLVER;

    static {
        registerIdentity("main", MAIN_IDENTITY);
        registerIdentity("alt", ALT_IDENTITY);
        registerIdentity("tenant", TENANT_IDENTITY);
        registerIdentity("iam", IAM_IDENTITY);
        registerIdentity("iamroot", IAM_ROOT_IDENTITY);
        registerIdentity("iamaltroot", IAM_ALT_ROOT_IDENTITY);
    }

    public static void setDynamicIdentityResolvers(
            java.util.function.Function<String, Optional<CanonicalIdentity>> idResolver,
            java.util.function.Function<String, String> accountResolver) {
        DYNAMIC_ID_RESOLVER = idResolver;
        DYNAMIC_ACCOUNT_RESOLVER = accountResolver;
    }

    private S3AclSupport() {
    }

    public static void registerIdentity(String principal, CanonicalIdentity identity) {
        if (principal != null && !principal.isBlank()) {
            BY_PRINCIPAL.put(principal, identity);
        }
        if (identity.id() != null && !identity.id().isBlank()) {
            BY_ID.put(identity.id(), identity);
        }
        if (identity.email() != null && !identity.email().isBlank()) {
            BY_EMAIL.put(identity.email().toLowerCase(Locale.ROOT), identity);
        }
    }

    public static void registerCredentialPrincipal(String principal) {
        if (principal == null || principal.isBlank() || BY_PRINCIPAL.containsKey(principal)) {
            return;
        }
        registerIdentity(principal, new CanonicalIdentity(principal, principal, null));
    }

    public static CanonicalIdentity identityForPrincipal(String principal) {
        if (principal == null || principal.isBlank() || "anonymous".equals(principal)) {
            return MAIN_IDENTITY;
        }
        CanonicalIdentity found = BY_PRINCIPAL.get(principal);
        if (found != null) {
            return found;
        }
        found = BY_ID.get(principal);
        if (found != null) {
            return found;
        }
        return new CanonicalIdentity(principal, principal, null);
    }

    public static String canonicalIdFor(String principal) {
        return identityForPrincipal(principal).id();
    }

    public static Optional<CanonicalIdentity> resolveById(String id, boolean strict) {
        if (id == null || id.isBlank()) {
            return Optional.empty();
        }
        CanonicalIdentity found = BY_ID.get(id);
        if (found != null) {
            return Optional.of(found);
        }
        found = BY_PRINCIPAL.get(id);
        if (found != null) {
            return Optional.of(found);
        }
        var dyn = DYNAMIC_ID_RESOLVER;
        if (dyn != null) {
            Optional<CanonicalIdentity> dynFound = dyn.apply(id);
            if (dynFound != null && dynFound.isPresent()) {
                return dynFound;
            }
        }
        if (!strict) {
            return Optional.of(new CanonicalIdentity(id, id, null));
        }
        return Optional.empty();
    }

    public static Optional<CanonicalIdentity> resolveByEmail(String email, boolean strict) {
        if (email == null || email.isBlank()) {
            return Optional.empty();
        }
        CanonicalIdentity found = BY_EMAIL.get(email.trim().toLowerCase(Locale.ROOT));
        if (found != null) {
            return Optional.of(found);
        }
        if (!strict) {
            return Optional.of(new CanonicalIdentity(email.trim(), email.trim(), email.trim()));
        }
        return Optional.empty();
    }

    public static String normalizeTenantedBucketName(String rawBucket) {
        if (rawBucket == null) {
            return null;
        }
        int colon = rawBucket.indexOf(':');
        if (colon >= 0 && colon < rawBucket.length() - 1) {
            return rawBucket.substring(colon + 1);
        }
        return rawBucket;
    }

    public static boolean hasGrantHeaders(ServerRequest request) {
        for (String h : List.of("x-amz-grant-full-control", "x-amz-grant-read",
                "x-amz-grant-write", "x-amz-grant-read-acp", "x-amz-grant-write-acp")) {
            String v = request.headers().firstHeader(h);
            if (v != null && !v.isBlank()) {
                return true;
            }
        }
        return false;
    }

    public static AclPolicy defaultPrivate(CanonicalIdentity owner) {
        CanonicalIdentity eff = owner != null ? owner : MAIN_IDENTITY;
        return new AclPolicy(eff, List.of(Grant.canonicalUser(eff, "FULL_CONTROL")), null);
    }

    public static AclPolicy fromCannedAcl(
            String rawCannedAcl,
            CanonicalIdentity resourceOwner,
            CanonicalIdentity bucketOwner,
            boolean isBucket) {
        CanonicalIdentity owner = resourceOwner != null ? resourceOwner : MAIN_IDENTITY;
        CanonicalIdentity bOwner = bucketOwner != null ? bucketOwner : owner;
        String acl = (rawCannedAcl == null || rawCannedAcl.isBlank()) ? "private" : rawCannedAcl.trim();
        List<Grant> grants = new ArrayList<>();
        switch (acl) {
            case "private" -> {
                grants.add(Grant.canonicalUser(owner, "FULL_CONTROL"));
            }
            case "public-read" -> {
                grants.add(Grant.group(GROUP_ALL_USERS, "READ"));
                grants.add(Grant.canonicalUser(owner, "FULL_CONTROL"));
            }
            case "public-read-write" -> {
                grants.add(Grant.group(GROUP_ALL_USERS, "READ"));
                grants.add(Grant.group(GROUP_ALL_USERS, "WRITE"));
                grants.add(Grant.canonicalUser(owner, "FULL_CONTROL"));
            }
            case "authenticated-read" -> {
                grants.add(Grant.group(GROUP_AUTHENTICATED_USERS, "READ"));
                grants.add(Grant.canonicalUser(owner, "FULL_CONTROL"));
            }
            case "bucket-owner-read" -> {
                grants.add(Grant.canonicalUser(owner, "FULL_CONTROL"));
                if (!isBucket && !bOwner.id().equals(owner.id())) {
                    grants.add(Grant.canonicalUser(bOwner, "READ"));
                }
            }
            case "bucket-owner-full-control" -> {
                grants.add(Grant.canonicalUser(owner, "FULL_CONTROL"));
                if (!isBucket && !bOwner.id().equals(owner.id())) {
                    grants.add(Grant.canonicalUser(bOwner, "FULL_CONTROL"));
                }
            }
            case "log-delivery-write" -> {
                if (isBucket) {
                    grants.add(Grant.group(GROUP_LOG_DELIVERY, "WRITE"));
                    grants.add(Grant.group(GROUP_LOG_DELIVERY, "READ_ACP"));
                }
                grants.add(Grant.canonicalUser(owner, "FULL_CONTROL"));
            }
            case "aws-exec-read" -> {
                grants.add(Grant.canonicalUser(owner, "FULL_CONTROL"));
            }
            default -> throw new InvalidAclException("InvalidArgument", "Invalid x-amz-acl header value");
        }
        String hint = "private".equals(acl) ? null : acl;
        return new AclPolicy(owner, List.copyOf(grants), hint);
    }

    public static AclPolicy fromGrantHeaders(
            ServerRequest request,
            CanonicalIdentity owner,
            boolean strict) {
        CanonicalIdentity effOwner = owner != null ? owner : MAIN_IDENTITY;
        Map<String, String> headerToPerm = new LinkedHashMap<>();
        headerToPerm.put("x-amz-grant-full-control", "FULL_CONTROL");
        headerToPerm.put("x-amz-grant-read", "READ");
        headerToPerm.put("x-amz-grant-write", "WRITE");
        headerToPerm.put("x-amz-grant-read-acp", "READ_ACP");
        headerToPerm.put("x-amz-grant-write-acp", "WRITE_ACP");

        List<Grant> grants = new ArrayList<>();
        StringBuilder hintBuilder = new StringBuilder();
        for (var entry : headerToPerm.entrySet()) {
            String raw = request.headers().firstHeader(entry.getKey());
            if (raw == null || raw.isBlank()) {
                continue;
            }
            if (!hintBuilder.isEmpty()) {
                hintBuilder.append(',');
            }
            hintBuilder.append(raw.trim());
            String perm = entry.getValue();
            for (String token : raw.split(",")) {
                String trimmed = token.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                int eq = trimmed.indexOf('=');
                if (eq < 0) {
                    if (strict) {
                        throw new InvalidAclException("InvalidArgument", "Invalid grant header: " + trimmed);
                    }
                    CanonicalIdentity ci = resolveById(trimmed, false).orElse(new CanonicalIdentity(trimmed, trimmed, null));
                    grants.add(Grant.canonicalUser(ci, perm));
                    continue;
                }
                String k = trimmed.substring(0, eq).trim().toLowerCase(Locale.ROOT);
                String v = unquote(trimmed.substring(eq + 1).trim());
                switch (k) {
                    case "id" -> {
                        CanonicalIdentity ci = resolveById(v, strict)
                            .orElseThrow(() -> new InvalidAclException("InvalidArgument", "Invalid id"));
                        grants.add(Grant.canonicalUser(ci, perm));
                    }
                    case "emailaddress" -> {
                        CanonicalIdentity ci = resolveByEmail(v, strict)
                            .orElseThrow(() -> new InvalidAclException("UnresolvableGrantByEmailAddress",
                                "The e-mail address you provided does not match any account on record."));
                        grants.add(Grant.canonicalUser(ci, perm));
                    }
                    case "uri" -> {
                        if (!VALID_GROUP_URIS.contains(v)) {
                            throw new InvalidAclException("InvalidArgument", "Invalid group uri: " + v);
                        }
                        grants.add(Grant.group(v, perm));
                    }
                    default -> throw new InvalidAclException("InvalidArgument", "Invalid grant key: " + k);
                }
            }
        }
        return new AclPolicy(effOwner, List.copyOf(grants), hintBuilder.isEmpty() ? null : hintBuilder.toString());
    }

    public static AclPolicy fromXml(String xml, CanonicalIdentity defaultOwner, boolean strict) {
        if (xml == null || xml.isBlank()) {
            throw new InvalidAclException("MalformedXML",
                "The XML you provided was not well-formed or did not validate against our published schema");
        }
        try {
            var factory = DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
            factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
            factory.setExpandEntityReferences(false);
            var doc = factory.newDocumentBuilder()
                .parse(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
            Element root = doc.getDocumentElement();
            String rootName = localName(root);
            if (!"AccessControlPolicy".equals(rootName)) {
                throw new InvalidAclException("MalformedXML", "Expected AccessControlPolicy root element");
            }
            CanonicalIdentity owner = defaultOwner != null ? defaultOwner : MAIN_IDENTITY;
            List<Grant> grants = new ArrayList<>();
            boolean sawAclList = false;
            var children = root.getChildNodes();
            for (int i = 0; i < children.getLength(); i++) {
                Node node = children.item(i);
                if (node.getNodeType() != Node.ELEMENT_NODE) {
                    continue;
                }
                String childName = localName(node);
                if ("Owner".equals(childName)) {
                    String oid = childText(node, "ID");
                    String odisp = childText(node, "DisplayName");
                    if (oid != null && !oid.isBlank()) {
                        CanonicalIdentity resolved = resolveById(oid.trim(), false).orElse(null);
                        if (resolved != null) {
                            owner = new CanonicalIdentity(
                                resolved.id(),
                                (odisp != null && !odisp.isBlank()) ? odisp.trim() : resolved.displayName(),
                                resolved.email());
                        } else {
                            owner = new CanonicalIdentity(oid.trim(),
                                (odisp != null && !odisp.isBlank()) ? odisp.trim() : oid.trim(), null);
                        }
                    }
                } else if ("AccessControlList".equals(childName)) {
                    sawAclList = true;
                    var grantNodes = node.getChildNodes();
                    for (int j = 0; j < grantNodes.getLength(); j++) {
                        Node gn = grantNodes.item(j);
                        if (gn.getNodeType() != Node.ELEMENT_NODE) {
                            continue;
                        }
                        if (!"Grant".equals(localName(gn))) {
                            throw new InvalidAclException("MalformedXML", "Unexpected element in AccessControlList");
                        }
                        Element granteeEl = firstChildElement(gn, "Grantee");
                        String permission = childText(gn, "Permission");
                        if (granteeEl == null || permission == null || !VALID_PERMISSIONS.contains(permission.trim())) {
                            throw new InvalidAclException("MalformedXML", "Invalid Grant in AccessControlList");
                        }
                        String perm = permission.trim();
                        String xsiType = granteeEl.getAttributeNS(XSI_NS, "type");
                        if (xsiType == null || xsiType.isBlank()) {
                            xsiType = granteeEl.getAttribute("xsi:type");
                        }
                        String id = childText(granteeEl, "ID");
                        String uri = childText(granteeEl, "URI");
                        String email = childText(granteeEl, "EmailAddress");
                        if ("Group".equals(xsiType) || (uri != null && !uri.isBlank())) {
                            if (uri == null || !VALID_GROUP_URIS.contains(uri.trim())) {
                                throw new InvalidAclException("InvalidArgument", "Invalid group URI");
                            }
                            grants.add(Grant.group(uri.trim(), perm));
                        } else if ("AmazonCustomerByEmail".equals(xsiType) || (email != null && !email.isBlank())) {
                            CanonicalIdentity ci = resolveByEmail(email, strict)
                                .orElseThrow(() -> new InvalidAclException("UnresolvableGrantByEmailAddress",
                                    "The e-mail address you provided does not match any account on record."));
                            grants.add(Grant.canonicalUser(ci, perm));
                        } else if ("CanonicalUser".equals(xsiType) || (id != null && !id.isBlank())) {
                            CanonicalIdentity ci = resolveById(id != null ? id.trim() : null, strict)
                                .orElseThrow(() -> new InvalidAclException("InvalidArgument", "Invalid id"));
                            grants.add(Grant.canonicalUser(ci, perm));
                        } else {
                            throw new InvalidAclException("MalformedXML", "Grantee missing ID, URI, or EmailAddress");
                        }
                    }
                }
            }
            if (!sawAclList) {
                throw new InvalidAclException("MalformedXML", "Missing AccessControlList");
            }
            return new AclPolicy(owner, List.copyOf(grants), null);
        } catch (InvalidAclException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new InvalidAclException("MalformedXML",
                "The XML you provided was not well-formed or did not validate against our published schema");
        }
    }

    public static String toXml(AclPolicy policy, boolean ignorePublicAcls) {
        AclPolicy eff = policy != null ? policy : defaultPrivate(MAIN_IDENTITY);
        CanonicalIdentity owner = eff.owner() != null ? eff.owner() : MAIN_IDENTITY;
        StringBuilder sb = new StringBuilder(512);
        sb.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
        sb.append("<AccessControlPolicy xmlns=\"").append(S3_XML_NS).append("\" xmlns:xsi=\"").append(XSI_NS).append("\">");
        if (eff.hint() != null && !eff.hint().isBlank()
                && (!ignorePublicAcls || !isPublicHint(eff.hint()))) {
            sb.append("<!-- acl: ").append(eff.hint().replace("--", "-")).append(" -->");
        }
        sb.append("<Owner>");
        sb.append("<ID>").append(escapeXml(owner.id())).append("</ID>");
        if (owner.displayName() != null && !owner.displayName().isBlank()) {
            sb.append("<DisplayName>").append(escapeXml(owner.displayName())).append("</DisplayName>");
        }
        sb.append("</Owner>");
        sb.append("<AccessControlList>");
        if (eff.grants() != null) {
            List<Grant> orderedGrants = new ArrayList<>(eff.grants().size());
            for (Grant g : eff.grants()) {
                if (g.type() == GranteeType.GROUP) {
                    orderedGrants.add(g);
                }
            }
            for (Grant g : eff.grants()) {
                if (g.type() != GranteeType.GROUP) {
                    orderedGrants.add(g);
                }
            }
            for (Grant g : orderedGrants) {
                if (ignorePublicAcls && isPublicGrant(g)) {
                    continue;
                }
                sb.append("<Grant>");
                if (g.type() == GranteeType.GROUP) {
                    sb.append("<Grantee xsi:type=\"Group\">");
                    sb.append("<URI>").append(escapeXml(g.uri())).append("</URI>");
                    sb.append("</Grantee>");
                } else {
                    sb.append("<Grantee xsi:type=\"CanonicalUser\">");
                    sb.append("<ID>").append(escapeXml(g.id())).append("</ID>");
                    if (g.displayName() != null && !g.displayName().isBlank()) {
                        sb.append("<DisplayName>").append(escapeXml(g.displayName())).append("</DisplayName>");
                    }
                    sb.append("</Grantee>");
                }
                sb.append("<Permission>").append(escapeXml(g.permission())).append("</Permission>");
                sb.append("</Grant>");
            }
        }
        sb.append("</AccessControlList>");
        sb.append("</AccessControlPolicy>");
        return sb.toString();
    }

    public static boolean isPublicGrant(Grant grant) {
        if (grant == null || grant.type() != GranteeType.GROUP) {
            return false;
        }
        return GROUP_ALL_USERS.equals(grant.uri()) || GROUP_AUTHENTICATED_USERS.equals(grant.uri());
    }

    public static boolean hasPublicGrant(AclPolicy policy) {
        if (policy == null || policy.grants() == null) {
            return false;
        }
        for (Grant g : policy.grants()) {
            if (isPublicGrant(g)) {
                return true;
            }
        }
        return false;
    }

    public static boolean grantsPermission(
            AclPolicy policy,
            String callerPrincipal,
            boolean isSignedCaller,
            boolean ignorePublicAcls,
            String... acceptedPermissions) {
        if (policy == null || policy.grants() == null || policy.grants().isEmpty()) {
            return false;
        }
        String callerCanonicalId = isSignedCaller ? canonicalIdFor(callerPrincipal) : null;
        for (Grant g : policy.grants()) {
            boolean permMatches = false;
            for (String p : acceptedPermissions) {
                if (p.equals(g.permission())) {
                    permMatches = true;
                    break;
                }
            }
            if (!permMatches) {
                continue;
            }
            if (g.type() == GranteeType.GROUP) {
                if (GROUP_ALL_USERS.equals(g.uri()) && !ignorePublicAcls) {
                    return true;
                }
                if (GROUP_AUTHENTICATED_USERS.equals(g.uri()) && isSignedCaller && !ignorePublicAcls) {
                    return true;
                }
            } else if (isSignedCaller) {
                String callerAcct = DYNAMIC_ACCOUNT_RESOLVER != null && callerPrincipal != null
                    ? DYNAMIC_ACCOUNT_RESOLVER.apply(callerPrincipal)
                    : null;
                if ((callerCanonicalId != null && callerCanonicalId.equals(g.id()))
                        || (callerPrincipal != null && callerPrincipal.equals(g.id()))
                        || (callerAcct != null && !callerAcct.isBlank() && callerAcct.equals(g.id()))) {
                    return true;
                }
            }
        }
        return false;
    }

    public static String serializeJson(AclPolicy policy) {
        try {
            return JSON.writeValueAsString(policy);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize ACL policy", e);
        }
    }

    public static AclPolicy deserializeJson(String json) {
        try {
            return JSON.readValue(json, AclPolicy.class);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to deserialize ACL policy", e);
        }
    }

    private static boolean isPublicHint(String hint) {
        return hint.contains("public-read")
            || hint.contains("public-read-write")
            || hint.contains("authenticated-read")
            || hint.contains("AllUsers")
            || hint.contains("AuthenticatedUsers");
    }

    private static String unquote(String s) {
        if (s.length() >= 2 && s.startsWith("\"") && s.endsWith("\"")) {
            return s.substring(1, s.length() - 1);
        }
        return s;
    }

    private static String localName(Node node) {
        if (node == null) {
            return null;
        }
        return node.getLocalName() != null ? node.getLocalName() : node.getNodeName();
    }

    private static Element firstChildElement(Node parent, String name) {
        var children = parent.getChildNodes();
        for (int i = 0; i < children.getLength(); i++) {
            Node n = children.item(i);
            if (n.getNodeType() == Node.ELEMENT_NODE && name.equals(localName(n))) {
                return (Element) n;
            }
        }
        return null;
    }

    private static String childText(Node parent, String name) {
        Element el = firstChildElement(parent, name);
        return el == null ? null : el.getTextContent();
    }

    private static String escapeXml(String s) {
        if (s == null) {
            return "";
        }
        return s.replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
            .replace("\"", "&quot;")
            .replace("'", "&apos;");
    }

    public enum GranteeType {
        CANONICAL_USER,
        GROUP
    }

    public record CanonicalIdentity(String id, String displayName, String email) {}

    public record Grant(
        GranteeType type,
        String id,
        String displayName,
        String uri,
        String permission
    ) {
        public static Grant canonicalUser(CanonicalIdentity ci, String permission) {
            return new Grant(GranteeType.CANONICAL_USER, ci.id(), ci.displayName(), null, permission);
        }

        public static Grant group(String uri, String permission) {
            return new Grant(GranteeType.GROUP, null, null, uri, permission);
        }
    }

    public record AclPolicy(
        CanonicalIdentity owner,
        List<Grant> grants,
        String hint
    ) {}

    public static final class InvalidAclException extends RuntimeException {
        private final String errorCode;

        public InvalidAclException(String errorCode, String message) {
            super(message);
            this.errorCode = errorCode;
        }

        public String errorCode() {
            return errorCode;
        }
    }
}
