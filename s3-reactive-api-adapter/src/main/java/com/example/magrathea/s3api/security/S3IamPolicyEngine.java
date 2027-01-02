package com.example.magrathea.s3api.security;

import org.springframework.http.HttpHeaders;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.util.MultiValueMap;
import org.springframework.web.server.ServerWebExchange;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * AWS IAM and S3 Bucket Policy evaluation engine (ADR 0134).
 *
 * <p>Evaluates {@code Effect}, {@code Principal}/{@code NotPrincipal}, {@code Action}/{@code NotAction},
 * {@code Resource}/{@code NotResource} with {@code ${aws:...}} policy variable interpolation, and
 * full {@code Condition} blocks ({@code String*}, {@code Arn*}, {@code Numeric*}, {@code Date*},
 * {@code Bool}, {@code Null}, {@code IpAddress}/{@code NotIpAddress} IPv4 &amp; IPv6 CIDR without DNS
 * resolution, plus {@code ForAnyValue:}/{@code ForAllValues:} set prefixes and {@code ...IfExists}).</p>
 *
 * <p>Fail-closed safety invariants:</p>
 * <ul>
 *   <li>Malformed JSON, invalid statement schemas, or unknown operators on {@code Deny} statements
 *       always return {@link PolicyDecision#EXPLICIT_DENY}.</li>
 *   <li>{@code PublicAccessBlock.restrictPublicBuckets} suppresses wildcard/cross-account {@code Allow}
 *       grants on bucket policies while never weakening {@code Deny} statements.</li>
 *   <li>When a legacy local short principal carries no mapped {@code principalArn} or {@code accountId}
 *       ({@code REQ-SEC-019}), {@code Deny} constraints targeting an ARN or account evaluate
 *       conservatively as matching (fail-closed), while {@code Allow} constraints never match.</li>
 * </ul>
 */
public final class S3IamPolicyEngine {

    private static final JsonMapper POLICY_MAPPER = JsonMapper.builder(
        JsonFactory.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build()).build();

    private S3IamPolicyEngine() {
    }

    public enum PolicyDecision {
        EXPLICIT_DENY,
        EXPLICIT_ALLOW,
        IMPLICIT_DENY
    }

    public record PolicyEvalContext(
        String principal,
        String accessKey,
        String principalArn,
        String accountId,
        boolean authenticated,
        String action,
        String bucket,
        String key,
        String bucketOwnerAccountId,
        boolean restrictPublicBuckets,
        Map<String, List<String>> conditionValues
    ) {
        public PolicyEvalContext {
            principal = principal == null ? "" : principal;
            action = action == null ? S3RouteAuthorization.UNCLASSIFIED_ACTION : action;
            bucket = bucket == null ? "" : bucket;
            key = key == null ? "" : key;
            Map<String, List<String>> normalized = new LinkedHashMap<>();
            if (conditionValues != null) {
                conditionValues.forEach((k, v) -> {
                    if (k != null && !k.isBlank() && v != null) {
                        normalized.put(k.toLowerCase(Locale.ROOT), List.copyOf(v));
                    }
                });
            }
            putSingleIfAbsent(normalized, "aws:username", deriveUsername(principal, principalArn));
            putSingleIfAbsent(normalized, "aws:userid",
                accessKey != null && !accessKey.isBlank() ? accessKey : principal);
            if (principalArn != null && !principalArn.isBlank()) {
                putSingleIfAbsent(normalized, "aws:principalarn", principalArn);
            }
            if (accountId != null && !accountId.isBlank()) {
                putSingleIfAbsent(normalized, "aws:principalaccount", accountId);
            }
            conditionValues = Collections.unmodifiableMap(normalized);
        }

        public static PolicyEvalContext minimal(String principal, String action, String bucket, String key) {
            String arn = principal != null && principal.startsWith("arn:") ? principal : null;
            String account = extractAccountFromArn(arn);
            return new PolicyEvalContext(
                principal,
                null,
                arn,
                account,
                principal != null && !principal.isBlank(),
                action,
                bucket,
                key,
                null,
                false,
                Map.of());
        }

        public static PolicyEvalContext fromExchange(
                S3AuthenticationToken auth,
                S3RouteAuthorization.Resource resource,
                ServerWebExchange exchange,
                String bucketOwnerAccountId,
                boolean restrictPublicBuckets,
                boolean trustForwardedFor,
                Instant now) {
            Map<String, List<String>> values = new LinkedHashMap<>();
            Instant evalNow = now != null ? now : Instant.now();
            values.put("aws:currenttime", List.of(evalNow.toString()));
            values.put("aws:epochtime", List.of(String.valueOf(evalNow.getEpochSecond())));

            if (exchange != null) {
                ServerHttpRequest req = exchange.getRequest();
                HttpHeaders headers = req.getHeaders();
                URI uri = req.getURI();

                boolean secure = "https".equalsIgnoreCase(uri.getScheme());
                if (!secure && trustForwardedFor) {
                    String proto = headers.getFirst("X-Forwarded-Proto");
                    secure = proto != null && "https".equalsIgnoreCase(proto.trim());
                }
                values.put("aws:securetransport", List.of(Boolean.toString(secure)));

                String sourceIp = resolveSourceIp(req, headers, trustForwardedFor);
                if (sourceIp != null && !sourceIp.isBlank()) {
                    values.put("aws:sourceip", List.of(sourceIp));
                }

                addHeaderIfPresent(values, "aws:referer", headers, HttpHeaders.REFERER);
                addHeaderIfPresent(values, "aws:useragent", headers, HttpHeaders.USER_AGENT);
                addHeaderIfPresent(values, "s3:x-amz-acl", headers, "x-amz-acl");
                addHeaderIfPresent(values, "s3:x-amz-grant-full-control", headers, "x-amz-grant-full-control");
                addHeaderIfPresent(values, "s3:x-amz-grant-read", headers, "x-amz-grant-read");
                addHeaderIfPresent(values, "s3:x-amz-grant-write", headers, "x-amz-grant-write");
                addHeaderIfPresent(values, "s3:x-amz-grant-read-acp", headers, "x-amz-grant-read-acp");
                addHeaderIfPresent(values, "s3:x-amz-grant-write-acp", headers, "x-amz-grant-write-acp");
                addHeaderIfPresent(values, "s3:x-amz-server-side-encryption", headers,
                    "x-amz-server-side-encryption");
                addHeaderIfPresent(values, "s3:x-amz-server-side-encryption-aws-kms-key-id", headers,
                    "x-amz-server-side-encryption-aws-kms-key-id");
                addHeaderIfPresent(values, "s3:x-amz-server-side-encryption-customer-algorithm", headers,
                    "x-amz-server-side-encryption-customer-algorithm");
                addHeaderIfPresent(values, "s3:x-amz-server-side-encryption-customer-key-md5", headers,
                    "x-amz-server-side-encryption-customer-key-MD5");
                addHeaderIfPresent(values, "s3:x-amz-storage-class", headers, "x-amz-storage-class");
                String copySource = headers.getFirst("x-amz-copy-source");
                if (copySource != null && !copySource.isBlank()) {
                    String normalizedCopySource = copySource.startsWith("/") ? copySource.substring(1) : copySource;
                    values.put("s3:x-amz-copy-source", List.of(normalizedCopySource));
                }
                addHeaderIfPresent(values, "s3:x-amz-metadata-directive", headers, "x-amz-metadata-directive");
                addHeaderIfPresent(values, "s3:x-amz-content-sha256", headers, "x-amz-content-sha256");

                String taggingHeader = headers.getFirst("x-amz-tagging");
                if (taggingHeader != null && !taggingHeader.isBlank()) {
                    parseRequestTagging(taggingHeader, values);
                }

                MultiValueMap<String, String> queryParams = req.getQueryParams();
                if (queryParams.containsKey("prefix")) {
                    String prefix = queryParams.getFirst("prefix");
                    values.put("s3:prefix", List.of(prefix == null ? "" : prefix));
                }
                if (queryParams.containsKey("delimiter")) {
                    String delimiter = queryParams.getFirst("delimiter");
                    values.put("s3:delimiter", List.of(delimiter == null ? "" : delimiter));
                }
                if (queryParams.containsKey("max-keys")) {
                    String maxKeys = queryParams.getFirst("max-keys");
                    if (maxKeys != null && !maxKeys.isBlank()) {
                        values.put("s3:max-keys", List.of(maxKeys));
                    }
                }
                if (queryParams.containsKey("versionId")) {
                    String versionId = queryParams.getFirst("versionId");
                    if (versionId != null && !versionId.isBlank()) {
                        values.put("s3:versionid", List.of(versionId));
                    }
                }
                boolean allowUnordered = "true".equalsIgnoreCase(queryParams.getFirst("allow-unordered"));
                values.put("rgw:allow-unordered", List.of(Boolean.toString(allowUnordered)));
            }

            return new PolicyEvalContext(
                auth != null ? auth.getName() : "",
                auth != null ? auth.accessKey() : null,
                auth != null ? auth.principalArn() : null,
                auth != null ? auth.accountId() : null,
                auth != null && auth.isSignedPrincipal(),
                resource.action(),
                resource.bucket(),
                resource.key(),
                bucketOwnerAccountId,
                restrictPublicBuckets,
                values);
        }

        public List<String> lookup(String conditionKey) {
            if (conditionKey == null) {
                return null;
            }
            return conditionValues.get(conditionKey.toLowerCase(Locale.ROOT));
        }

        public String firstValue(String conditionKey) {
            List<String> list = lookup(conditionKey);
            return (list == null || list.isEmpty()) ? null : list.get(0);
        }

        public boolean hasUnmappedArnIdentity() {
            return (principalArn == null || principalArn.isBlank())
                && (accountId == null || accountId.isBlank());
        }

        public String resourceArn() {
            if (bucket.isEmpty()) {
                return "arn:aws:s3:::*";
            }
            return "arn:aws:s3:::" + bucket + (key.isEmpty() ? "" : "/" + key);
        }

        private static void putSingleIfAbsent(Map<String, List<String>> map, String key, String val) {
            if (val != null && !val.isBlank()) {
                map.putIfAbsent(key, List.of(val));
            }
        }

        private static void addHeaderIfPresent(
                Map<String, List<String>> map, String condKey, HttpHeaders headers, String headerName) {
            List<String> raw = headers.get(headerName);
            if (raw != null && !raw.isEmpty()) {
                List<String> nonNull = raw.stream().filter(v -> v != null).toList();
                if (!nonNull.isEmpty()) {
                    map.put(condKey, nonNull);
                }
            }
        }

        private static void parseRequestTagging(String taggingHeader, Map<String, List<String>> values) {
            List<String> keys = new ArrayList<>();
            for (String pair : taggingHeader.split("&")) {
                int eq = pair.indexOf('=');
                if (eq <= 0) {
                    continue;
                }
                try {
                    String k = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
                    String v = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                    if (!k.isEmpty()) {
                        keys.add(k);
                        values.put(("s3:requestobjecttag/" + k).toLowerCase(Locale.ROOT), List.of(v));
                    }
                } catch (IllegalArgumentException ignored) {
                    // Malformed percent encoding is handled by handler tag validation
                }
            }
            if (!keys.isEmpty()) {
                values.put("s3:requestobjecttagkeys", List.copyOf(keys));
            }
        }

        private static String resolveSourceIp(
                ServerHttpRequest req, HttpHeaders headers, boolean trustForwardedFor) {
            if (trustForwardedFor) {
                String xff = headers.getFirst("X-Forwarded-For");
                if (xff != null && !xff.isBlank()) {
                    int comma = xff.indexOf(',');
                    String first = (comma >= 0 ? xff.substring(0, comma) : xff).trim();
                    if (!first.isEmpty()) {
                        return stripZoneId(first);
                    }
                }
            }
            InetSocketAddress remote = req.getRemoteAddress();
            if (remote != null && remote.getAddress() != null) {
                return stripZoneId(remote.getAddress().getHostAddress());
            }
            return null;
        }

        private static String stripZoneId(String ip) {
            int pct = ip.indexOf('%');
            return pct >= 0 ? ip.substring(0, pct) : ip;
        }

        private static String deriveUsername(String principal, String principalArn) {
            if (principalArn != null && !principalArn.isBlank()) {
                int userIdx = principalArn.indexOf(":user/");
                if (userIdx >= 0 && userIdx + 6 < principalArn.length()) {
                    String pathAndName = principalArn.substring(userIdx + 6);
                    int lastSlash = pathAndName.lastIndexOf('/');
                    return lastSlash >= 0 ? pathAndName.substring(lastSlash + 1) : pathAndName;
                }
            }
            return principal;
        }
    }

    /**
     * Evaluates an identity-based IAM policy JSON document (where {@code Principal} is optional).
     */
    public static PolicyDecision evaluateIamPolicy(String policyJson, PolicyEvalContext ctx) {
        return evaluateDocument(policyJson, ctx, false);
    }

    /**
     * Evaluates an S3 Bucket Policy JSON document (where {@code Principal}/{@code NotPrincipal}
     * is required and {@code PublicAccessBlock.restrictPublicBuckets} applies to wildcard allows).
     */
    public static PolicyDecision evaluateBucketPolicy(String policyJson, PolicyEvalContext ctx) {
        return evaluateDocument(policyJson, ctx, true);
    }

    private static PolicyDecision evaluateDocument(
            String policyJson, PolicyEvalContext ctx, boolean requirePrincipal) {
        if (policyJson == null || policyJson.isBlank()) {
            return PolicyDecision.IMPLICIT_DENY;
        }
        try {
            JsonNode doc = POLICY_MAPPER.readTree(policyJson);
            if (doc == null || !doc.isObject()) {
                return PolicyDecision.EXPLICIT_DENY;
            }
            JsonNode statements = doc.path("Statement");
            List<JsonNode> stmtList = new ArrayList<>();
            if (statements.isObject()) {
                stmtList.add(statements);
            } else if (statements.isArray() && !statements.isEmpty()) {
                statements.forEach(stmtList::add);
            } else {
                return PolicyDecision.EXPLICIT_DENY;
            }

            boolean allowed = false;
            for (JsonNode stmt : stmtList) {
                StatementOutcome outcome = evaluateStatement(stmt, ctx, requirePrincipal);
                if (outcome == StatementOutcome.MALFORMED || outcome == StatementOutcome.DENY_MATCH) {
                    return PolicyDecision.EXPLICIT_DENY;
                }
                if (outcome == StatementOutcome.ALLOW_MATCH) {
                    allowed = true;
                }
            }
            return allowed ? PolicyDecision.EXPLICIT_ALLOW : PolicyDecision.IMPLICIT_DENY;
        } catch (JacksonException malformed) {
            return PolicyDecision.EXPLICIT_DENY;
        }
    }

    private enum StatementOutcome {
        ALLOW_MATCH,
        DENY_MATCH,
        NO_MATCH,
        MALFORMED
    }

    private static StatementOutcome evaluateStatement(
            JsonNode stmt, PolicyEvalContext ctx, boolean requirePrincipal) {
        if (stmt == null || !stmt.isObject()) {
            return StatementOutcome.MALFORMED;
        }
        JsonNode effectNode = stmt.path("Effect");
        if (!effectNode.isString()) {
            return StatementOutcome.MALFORMED;
        }
        String effectStr = effectNode.asString();
        boolean isDeny;
        if ("Deny".equals(effectStr)) {
            isDeny = true;
        } else if ("Allow".equals(effectStr)) {
            isDeny = false;
        } else {
            return StatementOutcome.MALFORMED;
        }

        // 1. Action / NotAction
        Boolean actionMatch = evaluateActionSelector(stmt, ctx.action());
        if (actionMatch == null) {
            return StatementOutcome.MALFORMED;
        }
        if (!actionMatch) {
            return StatementOutcome.NO_MATCH;
        }

        // 2. Resource / NotResource (with policy variable interpolation)
        Boolean resourceMatch;
        if (requirePrincipal && !stmt.has("Resource") && !stmt.has("NotResource")) {
            resourceMatch = Boolean.TRUE;
        } else {
            resourceMatch = evaluateResourceSelector(stmt, ctx, isDeny);
        }
        if (resourceMatch == null) {
            return StatementOutcome.MALFORMED;
        }
        if (!resourceMatch) {
            return StatementOutcome.NO_MATCH;
        }

        // 3. Principal / NotPrincipal
        boolean hasPrincipal = stmt.has("Principal");
        boolean hasNotPrincipal = stmt.has("NotPrincipal");
        if (hasPrincipal && hasNotPrincipal) {
            return StatementOutcome.MALFORMED;
        }
        if (requirePrincipal && !hasPrincipal && !hasNotPrincipal) {
            return StatementOutcome.MALFORMED;
        }
        if (hasPrincipal || hasNotPrincipal) {
            Boolean principalMatch = evaluatePrincipalSelector(stmt, ctx, isDeny, hasNotPrincipal);
            if (principalMatch == null) {
                return StatementOutcome.MALFORMED;
            }
            if (!principalMatch) {
                return StatementOutcome.NO_MATCH;
            }
        }

        // 4. Condition
        if (stmt.has("Condition")) {
            JsonNode condNode = stmt.get("Condition");
            if (condNode != null && !condNode.isNull()) {
                Boolean condMatch = evaluateConditionBlock(condNode, ctx, isDeny);
                if (condMatch == null) {
                    return StatementOutcome.MALFORMED;
                }
                if (!condMatch) {
                    return StatementOutcome.NO_MATCH;
                }
            }
        }

        return isDeny ? StatementOutcome.DENY_MATCH : StatementOutcome.ALLOW_MATCH;
    }

    // ─────────────────────────────────────────────────────
    //  Action & Resource Selectors
    // ─────────────────────────────────────────────────────

    private static Boolean evaluateActionSelector(JsonNode stmt, String actualAction) {
        boolean hasDirect = stmt.has("Action");
        boolean hasInverse = stmt.has("NotAction");
        if (hasDirect == hasInverse) {
            return null;
        }
        List<String> patterns = extractStringList(stmt.get(hasDirect ? "Action" : "NotAction"));
        if (patterns == null) {
            return null;
        }
        boolean matched = false;
        for (String pattern : patterns) {
            if (wildcardMatches(pattern, actualAction, true)) {
                matched = true;
                break;
            }
        }
        return hasInverse ? !matched : matched;
    }

    private static Boolean evaluateResourceSelector(JsonNode stmt, PolicyEvalContext ctx, boolean isDeny) {
        boolean hasDirect = stmt.has("Resource");
        boolean hasInverse = stmt.has("NotResource");
        if (hasDirect == hasInverse) {
            return null;
        }
        List<String> patterns = extractStringList(stmt.get(hasDirect ? "Resource" : "NotResource"));
        if (patterns == null) {
            return null;
        }
        String targetArn = ctx.resourceArn();
        boolean matched = false;
        boolean unresolvedVariableSeen = false;
        for (String rawPattern : patterns) {
            ExpandedPattern expanded = expandPolicyVariables(rawPattern, ctx);
            if (!expanded.resolved()) {
                unresolvedVariableSeen = true;
                continue;
            }
            if ("*".equals(expanded.value())
                    || wildcardMatches(expanded.value(), targetArn, false)) {
                matched = true;
                break;
            }
        }
        if (!matched && unresolvedVariableSeen) {
            if (isDeny) {
                return true;
            }
            if (hasInverse) {
                return false;
            }
        }
        return hasInverse ? !matched : matched;
    }

    // ─────────────────────────────────────────────────────
    //  Principal / NotPrincipal Selector
    // ─────────────────────────────────────────────────────

    private static Boolean evaluatePrincipalSelector(
            JsonNode stmt, PolicyEvalContext ctx, boolean isDeny, boolean inverse) {
        JsonNode node = stmt.get(inverse ? "NotPrincipal" : "Principal");
        if (node == null) {
            return null;
        }
        List<String> entries = new ArrayList<>();
        boolean wildcardPrincipal = false;
        if (node.isString()) {
            String val = node.asString();
            if ("*".equals(val)) {
                wildcardPrincipal = true;
                entries.add("*");
            } else {
                return null;
            }
        } else if (node.isObject()) {
            if (node.isEmpty()) {
                return null;
            }
            for (Map.Entry<String, JsonNode> field : node.properties()) {
                String type = field.getKey();
                JsonNode valNode = field.getValue();
                List<String> values = extractStringList(valNode);
                if (values == null) {
                    return null;
                }
                if ("AWS".equals(type) || "CanonicalUser".equals(type)) {
                    for (String v : values) {
                        if ("*".equals(v)) {
                            wildcardPrincipal = true;
                        }
                        entries.add(v);
                    }
                } else if ("Service".equals(type) || "Federated".equals(type)) {
                    // Service/Federated principals only match explicit service/federated ARNs
                    entries.addAll(values);
                } else {
                    return null;
                }
            }
        } else {
            return null;
        }

        // PublicAccessBlock.restrictPublicBuckets blocks wildcard/public Allow grants
        // unless the caller belongs to the bucket owner's account.
        if (!isDeny && !inverse && wildcardPrincipal && ctx.restrictPublicBuckets()) {
            boolean sameOwnerAccount = ctx.bucketOwnerAccountId() != null
                && !ctx.bucketOwnerAccountId().isBlank()
                && ctx.bucketOwnerAccountId().equals(ctx.accountId());
            if (!sameOwnerAccount) {
                return false;
            }
        }

        boolean anyMatched = false;
        boolean unmappedArnEntrySeen = false;
        String canonicalId = ctx.authenticated()
            ? com.example.magrathea.s3api.adapter.web.S3AclSupport.canonicalIdFor(ctx.principal())
            : null;
        for (String entry : entries) {
            if ("*".equals(entry)) {
                anyMatched = true;
                break;
            }
            if (!ctx.authenticated()) {
                continue;
            }
            if (entry.startsWith("arn:") || isAccountIdLiteral(entry)) {
                if (canonicalId != null && entry.equals("arn:aws:iam:::user/" + canonicalId)) {
                    anyMatched = true;
                    break;
                }
                if (ctx.hasUnmappedArnIdentity()) {
                    unmappedArnEntrySeen = true;
                    continue;
                }
                if (matchesMappedArnOrAccount(entry, ctx)) {
                    anyMatched = true;
                    break;
                }
            } else if (wildcardMatches(entry, ctx.principal(), false)
                    || (canonicalId != null && wildcardMatches(entry, canonicalId, false))) {
                anyMatched = true;
                break;
            }
        }

        if (unmappedArnEntrySeen && !anyMatched) {
            // REQ-SEC-019 fail-closed rule: unmapped local short principals fail closed on
            // ARN-scoped Deny statements and never match ARN-scoped Allow statements.
            return isDeny;
        }

        return inverse ? !anyMatched : anyMatched;
    }

    private static boolean matchesMappedArnOrAccount(String entry, PolicyEvalContext ctx) {
        if (isAccountIdLiteral(entry)) {
            return entry.equals(ctx.accountId());
        }
        String entryAccount = extractAccountFromArn(entry);
        if (entry.endsWith(":root") && entryAccount != null && entryAccount.equals(ctx.accountId())) {
            return true;
        }
        String principalArn = ctx.principalArn();
        if (principalArn != null && wildcardMatches(entry, principalArn, false)) {
            return true;
        }
        // Match assumed-role session ARN across both iam and sts service namespaces,
        // and match underlying role ARN when caller is an assumed-role session.
        if (principalArn != null && principalArn.contains(":assumed-role/")) {
            String altServiceArn = principalArn.startsWith("arn:aws:sts:")
                ? "arn:aws:iam:" + principalArn.substring("arn:aws:sts:".length())
                : (principalArn.startsWith("arn:aws:iam:")
                    ? "arn:aws:sts:" + principalArn.substring("arn:aws:iam:".length())
                    : principalArn);
            if (wildcardMatches(entry, altServiceArn, false)) {
                return true;
            }
            List<String> roleArns = ctx.lookup("magrathea:assumedrolearn");
            if (roleArns != null) {
                for (String ra : roleArns) {
                    if (ra != null && wildcardMatches(entry, ra, false)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    public static boolean bucketPolicyDirectlyNamesPrincipal(String policyJson, PolicyEvalContext ctx) {
        return bucketPolicyDirectlyMatchesArn(policyJson, ctx, false);
    }

    public static boolean bucketPolicyDirectlyNamesSessionArn(String policyJson, PolicyEvalContext ctx) {
        return bucketPolicyDirectlyMatchesArn(policyJson, ctx, true);
    }

    private static boolean bucketPolicyDirectlyMatchesArn(
            String policyJson, PolicyEvalContext ctx, boolean sessionOnly) {
        if (policyJson == null || policyJson.isBlank() || ctx.principalArn() == null) {
            return false;
        }
        try {
            JsonNode doc = POLICY_MAPPER.readTree(policyJson);
            if (doc == null || !doc.isObject()) return false;
            JsonNode statements = doc.path("Statement");
            List<JsonNode> stmtList = new ArrayList<>();
            if (statements.isObject()) {
                stmtList.add(statements);
            } else if (statements.isArray()) {
                statements.forEach(stmtList::add);
            }
            String pArn = ctx.principalArn();
            String altArn = pArn.startsWith("arn:aws:sts:")
                ? "arn:aws:iam:" + pArn.substring("arn:aws:sts:".length())
                : (pArn.startsWith("arn:aws:iam:")
                    ? "arn:aws:sts:" + pArn.substring("arn:aws:iam:".length())
                    : pArn);
            for (JsonNode stmt : stmtList) {
                if (!"Allow".equals(stmt.path("Effect").asString(""))) continue;
                if (evaluateStatement(stmt, ctx, true) != StatementOutcome.ALLOW_MATCH) continue;
                JsonNode pNode = stmt.get("Principal");
                if (pNode == null || !pNode.isObject()) continue;
                JsonNode awsNode = pNode.get("AWS");
                List<String> vals = extractStringList(awsNode);
                if (vals == null) continue;
                for (String v : vals) {
                    if ("*".equals(v) || v.endsWith(":root") || isAccountIdLiteral(v)) {
                        continue;
                    }
                    if (sessionOnly) {
                        if (v.contains(":assumed-role/")
                                && (wildcardMatches(v, pArn, false) || wildcardMatches(v, altArn, false))) {
                            return true;
                        }
                    } else if (wildcardMatches(v, pArn, false) || wildcardMatches(v, altArn, false)) {
                        return true;
                    }
                }
            }
        } catch (Exception ignored) {
        }
        return false;
    }

    static boolean isAccountIdLiteral(String s) {
        if (s == null) {
            return false;
        }
        if (s.length() == 12) {
            for (int i = 0; i < 12; i++) {
                char c = s.charAt(i);
                if (c < '0' || c > '9') return false;
            }
            return true;
        }
        if (s.length() == 20 && s.startsWith("RGW")) {
            for (int i = 3; i < 20; i++) {
                char c = s.charAt(i);
                if (c < '0' || c > '9') return false;
            }
            return true;
        }
        return false;
    }

    private static String extractAccountFromArn(String arn) {
        if (arn == null || !arn.startsWith("arn:")) {
            return null;
        }
        String[] parts = arn.split(":", 6);
        return (parts.length >= 5 && !parts[4].isBlank()) ? parts[4] : null;
    }

    // ─────────────────────────────────────────────────────
    //  Condition Block Evaluator
    // ─────────────────────────────────────────────────────

    private enum SetQualifier {
        DEFAULT,
        FOR_ANY_VALUE,
        FOR_ALL_VALUES
    }

    private static Boolean evaluateConditionBlock(
            JsonNode conditionBlock, PolicyEvalContext ctx, boolean isDeny) {
        if (!conditionBlock.isObject()) {
            return null;
        }
        for (Map.Entry<String, JsonNode> opEntry : conditionBlock.properties()) {
            String rawOperator = opEntry.getKey();
            JsonNode keyMapNode = opEntry.getValue();
            if (keyMapNode == null || !keyMapNode.isObject()) {
                return null;
            }
            ParsedOperator parsedOp = parseOperator(rawOperator);
            if (parsedOp == null) {
                // Unknown operator: fail closed (Deny matches, Allow does not match)
                if (isDeny) {
                    continue;
                }
                return false;
            }
            for (Map.Entry<String, JsonNode> keyEntry : keyMapNode.properties()) {
                String condKey = keyEntry.getKey();
                List<String> expectedValues = extractScalarList(keyEntry.getValue());
                if (expectedValues == null) {
                    return null;
                }
                boolean keyMatched = evaluateSingleConditionKey(
                    parsedOp, condKey, expectedValues, ctx, isDeny);
                if (!keyMatched) {
                    return false;
                }
            }
        }
        return true;
    }

    private record ParsedOperator(
        BaseOperator base,
        boolean negated,
        boolean ifExists,
        SetQualifier setQualifier
    ) {}

    private enum BaseOperator {
        STRING_EQUALS,
        STRING_EQUALS_IGNORE_CASE,
        STRING_LIKE,
        ARN_EQUALS,
        ARN_LIKE,
        NUMERIC_EQUALS,
        NUMERIC_LESS_THAN,
        NUMERIC_LESS_THAN_EQUALS,
        NUMERIC_GREATER_THAN,
        NUMERIC_GREATER_THAN_EQUALS,
        DATE_EQUALS,
        DATE_LESS_THAN,
        DATE_LESS_THAN_EQUALS,
        DATE_GREATER_THAN,
        DATE_GREATER_THAN_EQUALS,
        BOOL,
        NULL,
        IP_ADDRESS
    }

    private static ParsedOperator parseOperator(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        SetQualifier qualifier = SetQualifier.DEFAULT;
        String rest = raw;
        if (rest.startsWith("ForAnyValue:")) {
            qualifier = SetQualifier.FOR_ANY_VALUE;
            rest = rest.substring("ForAnyValue:".length());
        } else if (rest.startsWith("ForAllValues:")) {
            qualifier = SetQualifier.FOR_ALL_VALUES;
            rest = rest.substring("ForAllValues:".length());
        }
        boolean ifExists = false;
        if (rest.endsWith("IfExists") && !"NullIfExists".equals(rest)) {
            ifExists = true;
            rest = rest.substring(0, rest.length() - "IfExists".length());
        }
        return switch (rest) {
            case "StringEquals" -> new ParsedOperator(BaseOperator.STRING_EQUALS, false, ifExists, qualifier);
            case "StringNotEquals" -> new ParsedOperator(BaseOperator.STRING_EQUALS, true, ifExists, qualifier);
            case "StringEqualsIgnoreCase" ->
                new ParsedOperator(BaseOperator.STRING_EQUALS_IGNORE_CASE, false, ifExists, qualifier);
            case "StringNotEqualsIgnoreCase" ->
                new ParsedOperator(BaseOperator.STRING_EQUALS_IGNORE_CASE, true, ifExists, qualifier);
            case "StringLike" -> new ParsedOperator(BaseOperator.STRING_LIKE, false, ifExists, qualifier);
            case "StringNotLike" -> new ParsedOperator(BaseOperator.STRING_LIKE, true, ifExists, qualifier);
            case "ArnEquals" -> new ParsedOperator(BaseOperator.ARN_EQUALS, false, ifExists, qualifier);
            case "ArnNotEquals" -> new ParsedOperator(BaseOperator.ARN_EQUALS, true, ifExists, qualifier);
            case "ArnLike" -> new ParsedOperator(BaseOperator.ARN_LIKE, false, ifExists, qualifier);
            case "ArnNotLike" -> new ParsedOperator(BaseOperator.ARN_LIKE, true, ifExists, qualifier);
            case "NumericEquals" -> new ParsedOperator(BaseOperator.NUMERIC_EQUALS, false, ifExists, qualifier);
            case "NumericNotEquals" -> new ParsedOperator(BaseOperator.NUMERIC_EQUALS, true, ifExists, qualifier);
            case "NumericLessThan" -> new ParsedOperator(BaseOperator.NUMERIC_LESS_THAN, false, ifExists, qualifier);
            case "NumericLessThanEquals" ->
                new ParsedOperator(BaseOperator.NUMERIC_LESS_THAN_EQUALS, false, ifExists, qualifier);
            case "NumericGreaterThan" ->
                new ParsedOperator(BaseOperator.NUMERIC_GREATER_THAN, false, ifExists, qualifier);
            case "NumericGreaterThanEquals" ->
                new ParsedOperator(BaseOperator.NUMERIC_GREATER_THAN_EQUALS, false, ifExists, qualifier);
            case "DateEquals" -> new ParsedOperator(BaseOperator.DATE_EQUALS, false, ifExists, qualifier);
            case "DateNotEquals" -> new ParsedOperator(BaseOperator.DATE_EQUALS, true, ifExists, qualifier);
            case "DateLessThan" -> new ParsedOperator(BaseOperator.DATE_LESS_THAN, false, ifExists, qualifier);
            case "DateLessThanEquals" ->
                new ParsedOperator(BaseOperator.DATE_LESS_THAN_EQUALS, false, ifExists, qualifier);
            case "DateGreaterThan" -> new ParsedOperator(BaseOperator.DATE_GREATER_THAN, false, ifExists, qualifier);
            case "DateGreaterThanEquals" ->
                new ParsedOperator(BaseOperator.DATE_GREATER_THAN_EQUALS, false, ifExists, qualifier);
            case "Bool" -> new ParsedOperator(BaseOperator.BOOL, false, ifExists, qualifier);
            case "Null" -> new ParsedOperator(BaseOperator.NULL, false, false, qualifier);
            case "IpAddress" -> new ParsedOperator(BaseOperator.IP_ADDRESS, false, ifExists, qualifier);
            case "NotIpAddress" -> new ParsedOperator(BaseOperator.IP_ADDRESS, true, ifExists, qualifier);
            default -> null;
        };
    }

    private static boolean evaluateSingleConditionKey(
            ParsedOperator op,
            String condKey,
            List<String> rawExpectedValues,
            PolicyEvalContext ctx,
            boolean isDeny) {
        List<String> actualValues = ctx.lookup(condKey);
        boolean keyAbsent = (actualValues == null || actualValues.isEmpty());

        if (op.base() == BaseOperator.NULL) {
            boolean expectNull = rawExpectedValues.stream().anyMatch("true"::equalsIgnoreCase);
            boolean expectNotNull = rawExpectedValues.stream().anyMatch("false"::equalsIgnoreCase);
            return (expectNull && keyAbsent) || (expectNotNull && !keyAbsent);
        }

        String lowerKey = condKey.toLowerCase(Locale.ROOT);
        if (keyAbsent
                && isDeny
                && ctx.hasUnmappedArnIdentity()
                && ("aws:principalarn".equals(lowerKey) || "aws:principalaccount".equals(lowerKey))) {
            // REQ-SEC-019 conservative fail-closed behavior for unmapped short local principals.
            return true;
        }

        if (keyAbsent) {
            return op.ifExists();
        }

        List<String> expandedExpected = new ArrayList<>(rawExpectedValues.size());
        for (String rawExp : rawExpectedValues) {
            List<String> multi = expandPolicyVariablesMulti(rawExp, ctx);
            if (multi.isEmpty()) {
                if (isDeny) {
                    return true;
                }
                continue;
            }
            expandedExpected.addAll(multi);
        }
        if (expandedExpected.isEmpty()) {
            return false;
        }

        if (op.setQualifier() == SetQualifier.FOR_ALL_VALUES) {
            for (String actual : actualValues) {
                if (!matchesActualAgainstExpectedSet(op, actual, expandedExpected)) {
                    return false;
                }
            }
            return true;
        }

        // DEFAULT or FOR_ANY_VALUE:
        // For negated operators (StringNotEquals, NotIpAddress, etc.), AWS IAM requires that
        // NONE of the expected values match the actual value (NOR semantics on single-value keys).
        if (op.negated() && op.setQualifier() == SetQualifier.DEFAULT) {
            for (String actual : actualValues) {
                for (String expected : expandedExpected) {
                    if (matchesBaseValue(op.base(), actual, expected)) {
                        return false;
                    }
                }
            }
            return true;
        }

        for (String actual : actualValues) {
            if (matchesActualAgainstExpectedSet(op, actual, expandedExpected)) {
                return true;
            }
        }
        return false;
    }

    private static boolean matchesActualAgainstExpectedSet(
            ParsedOperator op, String actual, List<String> expectedList) {
        if (op.negated()) {
            for (String expected : expectedList) {
                if (matchesBaseValue(op.base(), actual, expected)) {
                    return false;
                }
            }
            return true;
        }
        for (String expected : expectedList) {
            if (matchesBaseValue(op.base(), actual, expected)) {
                return true;
            }
        }
        return false;
    }

    private static boolean matchesBaseValue(BaseOperator base, String actual, String expected) {
        return switch (base) {
            case STRING_EQUALS -> actual.equals(expected);
            case STRING_EQUALS_IGNORE_CASE -> actual.equalsIgnoreCase(expected);
            case STRING_LIKE -> wildcardMatches(expected, actual, false);
            case ARN_EQUALS, ARN_LIKE -> arnMatches(expected, actual);
            case NUMERIC_EQUALS -> compareDecimal(actual, expected, 0, true);
            case NUMERIC_LESS_THAN -> compareDecimal(actual, expected, -1, false);
            case NUMERIC_LESS_THAN_EQUALS -> compareDecimal(actual, expected, -1, true);
            case NUMERIC_GREATER_THAN -> compareDecimal(actual, expected, 1, false);
            case NUMERIC_GREATER_THAN_EQUALS -> compareDecimal(actual, expected, 1, true);
            case DATE_EQUALS -> compareInstant(actual, expected, 0, true);
            case DATE_LESS_THAN -> compareInstant(actual, expected, -1, false);
            case DATE_LESS_THAN_EQUALS -> compareInstant(actual, expected, -1, true);
            case DATE_GREATER_THAN -> compareInstant(actual, expected, 1, false);
            case DATE_GREATER_THAN_EQUALS -> compareInstant(actual, expected, 1, true);
            case BOOL -> parseStrictBoolean(actual) != null
                && parseStrictBoolean(actual).equals(parseStrictBoolean(expected));
            case IP_ADDRESS -> cidrContains(expected, actual);
            case NULL -> false;
        };
    }

    // ─────────────────────────────────────────────────────
    //  Policy Variable Interpolation (${aws:username}, etc.)
    // ─────────────────────────────────────────────────────

    private record ExpandedPattern(String value, boolean resolved) {}

    private static List<String> expandPolicyVariablesMulti(String pattern, PolicyEvalContext ctx) {
        String normalizedPattern = pattern.contains("%{")
            ? pattern.replace("%{", "${")
            : pattern;
        if (normalizedPattern.startsWith("${") && normalizedPattern.endsWith("}")
                && normalizedPattern.indexOf("${", 2) < 0) {
            String token = normalizedPattern.substring(2, normalizedPattern.length() - 1);
            if (!"*".equals(token) && !"?".equals(token) && !"$".equals(token) && token.indexOf(',') < 0) {
                List<String> all = ctx.lookup(token);
                if (all != null && !all.isEmpty()) {
                    return all;
                }
                return List.of();
            }
        }
        ExpandedPattern single = expandPolicyVariables(pattern, ctx);
        return single.resolved() ? List.of(single.value()) : List.of();
    }

    private static ExpandedPattern expandPolicyVariables(String pattern, PolicyEvalContext ctx) {
        String normalizedPattern = pattern.contains("%{")
            ? pattern.replace("%{", "${")
            : pattern;
        int dollar = normalizedPattern.indexOf("${");
        if (dollar < 0) {
            return new ExpandedPattern(normalizedPattern, true);
        }
        StringBuilder out = new StringBuilder(normalizedPattern.length() + 16);
        int cursor = 0;
        while (cursor < normalizedPattern.length()) {
            int start = normalizedPattern.indexOf("${", cursor);
            if (start < 0) {
                out.append(normalizedPattern, cursor, normalizedPattern.length());
                break;
            }
            out.append(normalizedPattern, cursor, start);
            int end = normalizedPattern.indexOf('}', start + 2);
            if (end < 0) {
                return new ExpandedPattern(normalizedPattern, false);
            }
            String token = normalizedPattern.substring(start + 2, end);
            if ("*".equals(token) || "?".equals(token) || "$".equals(token)) {
                out.append(token);
            } else {
                String defaultValue = null;
                int comma = token.indexOf(',');
                String keyName = token;
                if (comma > 0) {
                    keyName = token.substring(0, comma).trim();
                    String rawDef = token.substring(comma + 1).trim();
                    if (rawDef.length() >= 2 && rawDef.startsWith("'") && rawDef.endsWith("'")) {
                        defaultValue = rawDef.substring(1, rawDef.length() - 1);
                    } else {
                        defaultValue = rawDef;
                    }
                }
                String resolved = ctx.firstValue(keyName);
                if (resolved == null) {
                    if (defaultValue != null) {
                        resolved = defaultValue;
                    } else {
                        return new ExpandedPattern("", false);
                    }
                }
                out.append(resolved);
            }
            cursor = end + 1;
        }
        return new ExpandedPattern(out.toString(), true);
    }

    // ─────────────────────────────────────────────────────
    //  Typed Comparators (Wildcard, ARN, Numeric, Date, Bool, Pure-Literal IPv4/IPv6 CIDR)
    // ─────────────────────────────────────────────────────

    static boolean wildcardMatches(String pattern, String value, boolean caseInsensitive) {
        if (caseInsensitive) {
            pattern = pattern.toLowerCase(Locale.ROOT);
            value = value.toLowerCase(Locale.ROOT);
        }
        int p = 0;
        int v = 0;
        int star = -1;
        int retry = 0;
        while (v < value.length()) {
            if (p < pattern.length() && (pattern.charAt(p) == '?' || pattern.charAt(p) == value.charAt(v))) {
                p++;
                v++;
            } else if (p < pattern.length() && pattern.charAt(p) == '*') {
                star = p++;
                retry = v;
            } else if (star >= 0) {
                p = star + 1;
                v = ++retry;
            } else {
                return false;
            }
        }
        while (p < pattern.length() && pattern.charAt(p) == '*') {
            p++;
        }
        return p == pattern.length();
    }

    private static boolean arnMatches(String patternArn, String actualArn) {
        if ("*".equals(patternArn)) {
            return true;
        }
        String[] patParts = patternArn.split(":", 6);
        String[] actParts = actualArn.split(":", 6);
        if (patParts.length != 6 || actParts.length != 6) {
            return wildcardMatches(patternArn, actualArn, false);
        }
        for (int i = 0; i < 6; i++) {
            boolean ci = (i < 5);
            if (!wildcardMatches(patParts[i], actParts[i], ci)) {
                return false;
            }
        }
        return true;
    }

    private static boolean compareDecimal(String actualRaw, String expectedRaw, int sign, boolean allowEqual) {
        try {
            BigDecimal a = new BigDecimal(actualRaw.trim());
            BigDecimal e = new BigDecimal(expectedRaw.trim());
            int cmp = a.compareTo(e);
            if (cmp == 0) {
                return allowEqual;
            }
            return (sign < 0 && cmp < 0) || (sign > 0 && cmp > 0);
        } catch (NumberFormatException invalid) {
            return false;
        }
    }

    private static boolean compareInstant(String actualRaw, String expectedRaw, int sign, boolean allowEqual) {
        Instant a = parseInstantOrEpoch(actualRaw);
        Instant e = parseInstantOrEpoch(expectedRaw);
        if (a == null || e == null) {
            return false;
        }
        int cmp = a.compareTo(e);
        if (cmp == 0) {
            return allowEqual;
        }
        return (sign < 0 && cmp < 0) || (sign > 0 && cmp > 0);
    }

    private static Instant parseInstantOrEpoch(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String trimmed = raw.trim();
        try {
            return Instant.parse(trimmed);
        } catch (Exception ignored) {
            // fallback
        }
        try {
            return OffsetDateTime.parse(trimmed).toInstant();
        } catch (Exception ignored) {
            // fallback
        }
        try {
            long epochSeconds = Long.parseLong(trimmed);
            return Instant.ofEpochSecond(epochSeconds);
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private static Boolean parseStrictBoolean(String raw) {
        if ("true".equalsIgnoreCase(raw)) {
            return Boolean.TRUE;
        }
        if ("false".equalsIgnoreCase(raw)) {
            return Boolean.FALSE;
        }
        return null;
    }

    /**
     * Pure numeric IPv4 / IPv6 literal &amp; CIDR matcher. Never invokes {@code InetAddress.getByName}
     * so non-IP strings cannot trigger blocking DNS resolution on Netty event-loop threads.
     */
    static boolean cidrContains(String cidrOrIp, String candidateIp) {
        if (cidrOrIp == null || candidateIp == null) {
            return false;
        }
        String networkPart = cidrOrIp.trim();
        int slash = networkPart.indexOf('/');
        int prefixBits = -1;
        if (slash >= 0) {
            String prefixStr = networkPart.substring(slash + 1).trim();
            networkPart = networkPart.substring(0, slash).trim();
            try {
                prefixBits = Integer.parseInt(prefixStr);
            } catch (NumberFormatException invalid) {
                return false;
            }
        }
        byte[] netBytes = parseIpLiteral(networkPart);
        byte[] candBytes = parseIpLiteral(candidateIp.trim());
        if (netBytes == null || candBytes == null) {
            return false;
        }
        if (netBytes.length != candBytes.length) {
            candBytes = unwrapIpv4MappedIpv6(candBytes, netBytes.length);
            netBytes = unwrapIpv4MappedIpv6(netBytes, candBytes != null ? candBytes.length : -1);
            if (netBytes == null || candBytes == null || netBytes.length != candBytes.length) {
                return false;
            }
        }
        int maxBits = netBytes.length * Byte.SIZE;
        int effectivePrefix = slash < 0 ? maxBits : prefixBits;
        if (effectivePrefix < 0 || effectivePrefix > maxBits) {
            return false;
        }
        int fullBytes = effectivePrefix / Byte.SIZE;
        int remBits = effectivePrefix % Byte.SIZE;
        for (int i = 0; i < fullBytes; i++) {
            if (netBytes[i] != candBytes[i]) {
                return false;
            }
        }
        if (remBits > 0) {
            int mask = (0xFF << (Byte.SIZE - remBits)) & 0xFF;
            if ((netBytes[fullBytes] & mask) != (candBytes[fullBytes] & mask)) {
                return false;
            }
        }
        return true;
    }

    private static byte[] unwrapIpv4MappedIpv6(byte[] addr, int targetLen) {
        if (addr == null) {
            return null;
        }
        if (addr.length == targetLen) {
            return addr;
        }
        if (addr.length == 16 && targetLen == 4) {
            for (int i = 0; i < 10; i++) {
                if (addr[i] != 0) {
                    return addr;
                }
            }
            if ((addr[10] & 0xFF) == 0xFF && (addr[11] & 0xFF) == 0xFF) {
                return Arrays.copyOfRange(addr, 12, 16);
            }
        }
        return addr;
    }

    static byte[] parseIpLiteral(String literal) {
        if (literal == null || literal.isEmpty()) {
            return null;
        }
        String s = literal;
        if (s.startsWith("[") && s.endsWith("]") && s.length() > 2) {
            s = s.substring(1, s.length() - 1);
        }
        int pct = s.indexOf('%');
        if (pct >= 0) {
            s = s.substring(0, pct);
        }
        if (s.indexOf(':') >= 0) {
            return parseIpv6Literal(s);
        }
        return parseIpv4Literal(s);
    }

    private static byte[] parseIpv4Literal(String s) {
        String[] parts = s.split("\\.", -1);
        if (parts.length != 4) {
            return null;
        }
        byte[] out = new byte[4];
        for (int i = 0; i < 4; i++) {
            String part = parts[i];
            if (part.isEmpty() || part.length() > 3) {
                return null;
            }
            int val = 0;
            for (int j = 0; j < part.length(); j++) {
                char c = part.charAt(j);
                if (c < '0' || c > '9') {
                    return null;
                }
                val = val * 10 + (c - '0');
            }
            if (val > 255) {
                return null;
            }
            out[i] = (byte) val;
        }
        return out;
    }

    private static byte[] parseIpv6Literal(String s) {
        // Handle embedded IPv4 tail (e.g., ::ffff:192.168.1.10)
        int lastColon = s.lastIndexOf(':');
        if (lastColon >= 0 && s.indexOf('.', lastColon) >= 0) {
            byte[] v4 = parseIpv4Literal(s.substring(lastColon + 1));
            if (v4 == null) {
                return null;
            }
            String hexTail = Integer.toHexString(((v4[0] & 0xFF) << 8) | (v4[1] & 0xFF))
                + ":" + Integer.toHexString(((v4[2] & 0xFF) << 8) | (v4[3] & 0xFF));
            s = s.substring(0, lastColon + 1) + hexTail;
        }

        int doubleColon = s.indexOf("::");
        if (doubleColon >= 0 && s.indexOf("::", doubleColon + 1) >= 0) {
            return null;
        }
        String[] leftParts;
        String[] rightParts;
        if (doubleColon >= 0) {
            String left = s.substring(0, doubleColon);
            String right = s.substring(doubleColon + 2);
            leftParts = left.isEmpty() ? new String[0] : left.split(":", -1);
            rightParts = right.isEmpty() ? new String[0] : right.split(":", -1);
            if (leftParts.length + rightParts.length >= 8) {
                return null;
            }
        } else {
            leftParts = s.split(":", -1);
            rightParts = new String[0];
            if (leftParts.length != 8) {
                return null;
            }
        }

        byte[] out = new byte[16];
        for (int i = 0; i < leftParts.length; i++) {
            int word = parseHexWord16(leftParts[i]);
            if (word < 0) {
                return null;
            }
            out[i * 2] = (byte) (word >>> 8);
            out[i * 2 + 1] = (byte) word;
        }
        int rightStartGroup = 8 - rightParts.length;
        for (int i = 0; i < rightParts.length; i++) {
            int word = parseHexWord16(rightParts[i]);
            if (word < 0) {
                return null;
            }
            int idx = (rightStartGroup + i) * 2;
            out[idx] = (byte) (word >>> 8);
            out[idx + 1] = (byte) word;
        }
        return out;
    }

    private static int parseHexWord16(String h) {
        if (h == null || h.isEmpty() || h.length() > 4) {
            return -1;
        }
        int val = 0;
        for (int i = 0; i < h.length(); i++) {
            int digit = Character.digit(h.charAt(i), 16);
            if (digit < 0) {
                return -1;
            }
            val = (val << 4) | digit;
        }
        return val;
    }

    // ─────────────────────────────────────────────────────
    //  JSON Extraction Helpers
    // ─────────────────────────────────────────────────────

    private static List<String> extractStringList(JsonNode node) {
        if (node == null) {
            return null;
        }
        if (node.isString() && !node.asString().isBlank()) {
            return List.of(node.asString());
        }
        if (node.isArray() && !node.isEmpty()) {
            List<String> list = new ArrayList<>(node.size());
            for (JsonNode item : node) {
                if (!item.isString() || item.asString().isBlank()) {
                    return null;
                }
                list.add(item.asString());
            }
            return list;
        }
        return null;
    }

    private static List<String> extractScalarList(JsonNode node) {
        if (node == null) {
            return null;
        }
        if (node.isString()) {
            return List.of(node.asString());
        }
        if (node.isBoolean()) {
            return List.of(Boolean.toString(node.asBoolean()));
        }
        if (node.isNumber()) {
            return List.of(node.asString());
        }
        if (node.isArray() && !node.isEmpty()) {
            List<String> list = new ArrayList<>(node.size());
            for (JsonNode item : node) {
                if (item.isString()) {
                    list.add(item.asString());
                } else if (item.isBoolean()) {
                    list.add(Boolean.toString(item.asBoolean()));
                } else if (item.isNumber()) {
                    list.add(item.asString());
                } else {
                    return null;
                }
            }
            return list;
        }
        return null;
    }
}
